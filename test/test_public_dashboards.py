from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from http.client import HTTPConnection
import hashlib
import json
import re
from types import SimpleNamespace
import threading
import time

import pytest

from scripts import snapshot_data_refresh_services as snapshot_service
from scripts.serve_public_dashboards import (
    DashboardSessionUnavailable,
    InvalidPublicRequest,
    PublicRouteNotFound,
    PublicDashboardHandler,
    PublicDashboardServer,
    PublicTrafficObserver,
    TrafficAggregate,
    build_compact_tw_overview_status,
    build_public_overview,
    summarize_tw_status,
)
from stockagent.live.public_performance_history import PublicPerformanceHistoryStore
from stockagent.live.public_dashboards import (
    PUBLIC_INITIAL_POSITION_ROWS,
    PUBLIC_MAX_EVENT_ROWS,
    TokenBucketRateLimiter,
    UnsafePublicDashboardPayload,
    sanitize_taifex_history,
    sanitize_taifex_status,
    sanitize_tw_events,
    sanitize_tw_history,
    sanitize_tw_positions,
    sanitize_tw_signals,
    sanitize_tw_status,
    public_paper_signal_key,
)


@pytest.fixture(autouse=True)
def isolated_diagnostic_source(monkeypatch):
    # Public server unit fixtures use the repository for static assets, not
    # the operator's live 700-MB diagnostic journal. Real readback is separate.
    monkeypatch.setattr("stockagent.live.tw_day_trade_dashboard.dashboard_opening_attempt_rows",lambda _root:[])


def test_independent_diagnostic_is_observed_before_financial_revision_admission(monkeypatch):
    server=_test_server()
    events=[]
    rows=[{"source":"independent_diagnostic"}]
    monkeypatch.setattr("stockagent.live.tw_day_trade_dashboard.dashboard_opening_attempt_rows",
                        lambda root:events.append("diagnostic") or rows)
    def revision():
        events.append("revision")
        return server.cached_local_json(cache_key="revision-order",ttl_seconds=60,cache_control="no-store",
            builder=lambda:{"revision_token":"1","engine_revision_token":"1"})
    server.tw_revision=revision
    def build(**kwargs):
        events.append("financial")
        assert kwargs["_opening_attempt_rows"] is rows
        return {"simulation_only":True,"production_order_possible":False,"modes":[],
                "service_sync":{"revision_token":"1"}}
    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot",build)
    try:
        server.tw_status()
        diagnostic=events.index("diagnostic")
        assert events.index("financial")>diagnostic
        assert "revision" in events[diagnostic+1:events.index("financial")]
        assert events.count("diagnostic")==1
        server.tw_status()
        assert events.count("diagnostic")==1, "a fresh financial response must not rescan diagnostic history"
    finally:server.server_close()


def _keys(value: object) -> set[str]:
    found: set[str] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            found.add(str(key))
            found.update(_keys(item))
    elif isinstance(value, list):
        for item in value:
            found.update(_keys(item))
    return found


@pytest.mark.parametrize("product", ["tw-day-trade", "tw-overnight"])
def test_unrecorded_session_is_not_reported_as_a_service_failure(monkeypatch, product):
    def unavailable(*args, **kwargs):
        raise DashboardSessionUnavailable("private source path and source internals must stay private")
    monkeypatch.setattr(PublicDashboardHandler, "_api_response", unavailable)
    server = _test_server()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = HTTPConnection("127.0.0.1", server.server_address[1], timeout=3)
    try:
        connection.request("GET", f"/{product}/api/signals?date=2026-10-13")
        response = connection.getresponse()
        assert response.status == 404
        assert json.loads(response.read()) == {"health": "waiting", "error": "session_unavailable", "data_complete": False}
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_taifex_history_has_one_refresh_owner_not_stacked_stale_cache() -> None:
    calls = []
    server = SimpleNamespace(taifex_upstream="http://127.0.0.1:8765",
                             cached_json=lambda **kwargs: calls.append(kwargs))
    handler = PublicDashboardHandler.__new__(PublicDashboardHandler)
    handler.server = server
    handler._api_response("/taifex/api/history", "range=1d")
    assert calls[0]["cache_key"] == "taifex-history:1d"
    assert calls[0]["stale_grace_seconds"] == 0.0


def test_public_projections_fail_closed_on_non_simulation_payload() -> None:
    with pytest.raises(UnsafePublicDashboardPayload):
        sanitize_taifex_status(
            {"simulation_only": False, "production_order_possible": False}
        )
    with pytest.raises(UnsafePublicDashboardPayload):
        sanitize_tw_status({"simulation_only": True, "production_order_possible": True})


def test_public_signal_correlation_is_stable_scoped_opaque_and_not_an_upstream_override():
    from copy import deepcopy
    row = {"market": "tw_day_trade", "session_date": "2026-10-22", "signal_id": "private-internal-id",
        "public_signal_key": "untrusted", "symbol": "2330", "signal_source_path": "/private/path"}
    original = deepcopy(row)
    envelope = {"simulation_only": True, "production_order_possible": False}
    key = public_paper_signal_key(row)
    assert re.fullmatch(r"[a-f0-9]{32}", key)
    signal = sanitize_tw_signals({**envelope, "rows": [row]})["rows"][0]
    position = sanitize_tw_positions({**envelope, "rows": [row]})["rows"][0]
    mode = sanitize_tw_status({**envelope, "modes": [row]})["modes"][0]
    assert signal["public_signal_key"] == position["public_signal_key"] == mode["public_signal_key"] == key
    assert row == original
    assert not ({"signal_id", "signal_source_path"} & (_keys(signal) | _keys(position) | _keys(mode)))
    for field in ("market", "session_date", "signal_id"):
        different = {**row, field: "2026-10-21" if field == "session_date" else "different"}
        assert public_paper_signal_key(different) != key
        assert public_paper_signal_key({k: v for k, v in row.items() if k != field}) is None


def test_tw_status_keeps_opening_timing_history_without_repeating_mode_receipts() -> None:
    source = {
        "simulation_only": True,
        "production_order_possible": False,
        "opening_signal_latency": {
            "modes": [{"market": "today", "ready_from_0900_ms": 800}],
            "failure_count": 2,
            "failures": [{"reason_code": "old_attempt"}, {"reason_code": "source_pending"}],
            "latest_failures": [{"market": "today", "reason_code": "source_pending",
                                 "opening_input_coverage": {"active": 2309, "opens": 434}}],
            "trend": [
                {
                    "session_date": "2026-09-22",
                    "final_ready_ms": 800,
                    "failure_count": 1,
                    "modes": [{"market": "historical", "ready_from_0900_ms": 800}],
                    "failures": [{"reason": "source"}],
                }
            ],
        },
    }
    public = sanitize_tw_status(source)["opening_signal_latency"]
    assert public["modes"][0]["market"] == "today"
    assert "failures" not in public
    assert public["failure_count"] == 2
    assert public["latest_failures"] == source["opening_signal_latency"]["latest_failures"]
    assert len(source["opening_signal_latency"]["failures"]) == 2
    assert public["trend"] == [
        {"session_date": "2026-09-22", "final_ready_ms": 800, "failure_count": 1}
    ]
    assert source["opening_signal_latency"]["trend"][0]["modes"][0]["market"] == "historical"


def test_taifex_public_projection_removes_local_receipts() -> None:
    source = {
        "simulation_only": True,
        "production_order_possible": False,
        "sources": [{"name": "marks", "path": "marks.jsonl"}],
        "api_round_trip": {"result": "ok", "source_file": "private.json"},
        "active_cycle": {"cycle_id": "opaque", "status": "open"},
        "put_call_parity_tx": {
            "open_position": {"position_id": "private-position", "state": "open"}
        },
    }
    public = sanitize_taifex_status(source)
    assert public["sources"] == [{"name": "marks"}]
    assert public["api_round_trip"] == {"result": "ok"}
    assert public["active_cycle"] == {"status": "open"}
    assert "position_id" not in _keys(public)
    assert source["sources"][0]["path"] == "marks.jsonl"


@pytest.mark.parametrize("sanitizer", [sanitize_tw_status, sanitize_taifex_status])
def test_public_status_scrubs_nested_credential_fields_without_hiding_revision(
    sanitizer,
):
    source = {
        "simulation_only": True,
        "production_order_possible": False,
        "revision_token": "safe-revision",
        "health": "ok",
        "diagnostics": [
            {
                key: "DO-NOT-PUBLISH"
                for key in (
                    "api_key",
                    "apiSecret",
                    "Authorization",
                    "Cookie",
                    "password",
                    "access_token",
                    "refreshToken",
                    "private_key",
                    "account_id",
                    "broker_id",
                )
            }
        ],
    }
    public = sanitizer(source)
    assert "DO-NOT-PUBLISH" not in json.dumps(public)
    assert public["revision_token"] == "safe-revision"
    assert source["diagnostics"][0]["api_key"] == "DO-NOT-PUBLISH"


def test_taifex_history_is_an_explicit_allowlist() -> None:
    public = sanitize_taifex_history(
        {
            "dashboard_schema_version": 6,
            "history": [
                {
                    "strategy_id": "a",
                    "total_equity_twd": 101.1234,
                    "fixed_capital_return": 0.01234567891,
                    "gross_cash_twd": 99.0,
                    "history_source": "receipt_bidask",
                    "replay_id": "safe-replay-id",
                }
            ],
            "backfills": [
                {
                    "replay_id": "safe-replay-id",
                    "source": "receipt_bidask",
                    "source_coverage": [],
                    "path": "/private/path",
                }
            ],
            "record_counts": {"marks": 1},
            "private": "drop",
        }
    )
    assert "private" not in public
    assert public["history"] == [
        {
            "strategy_id": "a",
            "total_equity_twd": 101.12,
            "fixed_capital_return": 0.01234568,
            "history_source": "receipt_bidask",
            "replay_id": "safe-replay-id",
        }
    ]
    assert public["backfills"] == [
        {
            "replay_id": "safe-replay-id",
            "source": "receipt_bidask",
            "source_coverage": [],
        }
    ]


def test_taifex_history_scrubs_unexpected_nested_values_without_mutating_source() -> (
    None
):
    nested = {
        "visible": "ok",
        "api_key": "DO-NOT-PUBLISH",
        "child": {"access_token": "DO-NOT-PUBLISH", "value": 3},
    }
    source = {
        "history": [
            {
                "strategy_id": nested,
                "total_equity_twd": float("nan"),
                "private": "DO-NOT-PUBLISH",
            }
        ]
    }

    public = sanitize_taifex_history(source)

    assert public == {
        "history": [
            {
                "strategy_id": {"visible": "ok", "child": {"value": 3}},
                "total_equity_twd": None,
            }
        ]
    }
    assert nested["api_key"] == "DO-NOT-PUBLISH"


def test_tw_public_projection_scrubs_ids_paths_errors_and_bounds_events() -> None:
    rows = [
        {
            "order_id": f"order-{index}",
            "position_id": f"position-{index}",
            "market": "tw",
        }
        for index in range(PUBLIC_MAX_EVENT_ROWS + 10)
    ]
    public = sanitize_tw_status(
        {
            "simulation_only": True,
            "production_order_possible": False,
            "modes": [
                {
                    "checkpoint_path": "/private/checkpoint.pt",
                    "config_path": "/private/config.yaml",
                    "readiness_error": "secret traceback",
                    "eligibility_coverage": {
                        "twse": {"covered": False, "path": "/private", "error": "x"}
                    },
                }
            ],
            "positions": [{"position_id": "p", "signal_id": "s", "symbol": "2330"}],
            "orders": rows,
            "fills": rows,
            "events": rows,
            "payload_window": {},
            "source_contract": {
                "preopen": "artifacts/private.json",
                "signal": "private.parquet",
            },
            "operational_issues": [
                {
                    "severity": "error",
                    "code": "preopen_data_update_failed",
                    "title": "盤前模型資料準備失敗",
                    "detail": "盤前資料未完成。",
                    "public_error_message": "可公開的安全說明",
                    "calendar_error": "private traceback",
                }
            ],
            "benchmarks": [
                {
                    "benchmark_id": "tx",
                    "daily_return_previous_close_source": "/root/private.jsonl",
                    "last_roll_official_settlement_source_file": "/root/private.html",
                }
            ],
        }
    )
    forbidden = {
        "checkpoint_path",
        "config_path",
        "order_id",
        "position_id",
        "signal_id",
        "source_path",
        "path",
    }
    assert not (_keys(public) & forbidden)
    assert public["modes"][0]["readiness_error"] == "unavailable"
    assert public["orders"] == []
    assert public["fills"] == []
    assert public["events"] == []
    assert public["payload_window"]["orders"] == 0
    assert "artifacts/" not in public["source_contract"]["preopen"]
    assert public["operational_issues"][0]["code"] == ("preopen_data_update_failed")
    assert public["operational_issues"][0]["public_error_message"] == (
        "可公開的安全說明"
    )
    assert public["operational_issues"][0]["calendar_error"] == "unavailable"
    assert "last_roll_official_settlement_source_file" not in public["benchmarks"][0]
    assert "daily_return_previous_close_source" not in public["benchmarks"][0]


def test_tw_public_status_caps_initial_positions_without_mutating_source() -> None:
    positions = [
        {
            "position_id": f"private-{index}",
            "session_date": "2026-08-17",
            "market": "tw_day_trade",
            "symbol": str(index),
            "target_weight": index / 1_000,
            "signed_shares": 1_000,
        }
        for index in range(PUBLIC_INITIAL_POSITION_ROWS + 25)
    ]
    payload = {
        "simulation_only": True,
        "production_order_possible": False,
        "positions": positions,
        "marks": [
            {"market": "tw_day_trade", "minute": f"2026-08-17T09:0{index}:00"}
            for index in range(3)
        ],
        "payload_window": {"positions": len(positions), "marks": 3},
    }

    public = sanitize_tw_status(payload)

    assert len(public["positions"]) == PUBLIC_INITIAL_POSITION_ROWS
    assert public["payload_window"]["positions"] == len(positions)
    assert [row["minute"] for row in public["marks"]] == [
        "2026-08-17T09:01:00",
        "2026-08-17T09:02:00",
    ]
    assert public["payload_window"]["marks"] == 3
    assert len(payload["positions"]) == PUBLIC_INITIAL_POSITION_ROWS + 25
    assert len(payload["marks"]) == 3
    assert payload["positions"][0]["position_id"] == "private-0"


def test_tw_signal_projection_removes_internal_signal_id() -> None:
    public = sanitize_tw_signals(
        {
            "simulation_only": True,
            "production_order_possible": False,
            "private_runtime_state": "drop",
            "rows": [
                {
                    "signal_id": "private",
                    "signal_source_path": "/private/model/summary.json",
                    "symbol": "2330",
                    "bid": float("nan"),
                    "counterfactual_overnight_replay": True,
                    "sizing_capital_twd": 10_000_000.0,
                    "sizing_open_price": 100.0,
                    "open_reconstructed_at": "2026-09-03T09:01:00+08:00",
                }
            ],
            "opening_execution_audit": {
                "tw_day_trade": {
                    "nonzero_signal_count": 1,
                    "opening_price_covered_count": 1,
                }
            },
        }
    )
    assert public == {
        "simulation_only": True,
        "production_order_possible": False,
        "opening_execution_audit": {
            "tw_day_trade": {
                "nonzero_signal_count": 1,
                "opening_price_covered_count": 1,
            }
        },
        "rows": [
            {
                "symbol": "2330",
                "bid": None,
                "counterfactual_overnight_replay": True,
                "sizing_capital_twd": 10_000_000.0,
                "sizing_open_price": None,
                "open_reconstructed_at": "2026-09-03T09:01:00+08:00",
                "public_price_display": {
                    "contract": "public_quote_display_v2",
                    "withheld_fields": ["sizing_open_price"],
                    "withheld_reasons": {"sizing_open_price": "public_source_not_connected"},
                    "visible_fields": {},
                },
            }
        ],
    }
    assert "private_runtime_state" not in public
    json.dumps(public, allow_nan=False)
    with pytest.raises(UnsafePublicDashboardPayload):
        sanitize_tw_signals(
            {"simulation_only": False, "production_order_possible": False}
        )


@pytest.mark.parametrize("surface", ["signals", "positions", "status_positions", "status_modes"])
def test_counterfactual_origin_survives_public_projection_without_private_ids(surface):
    source_row = {
        "signal_id": "tw_day_trade-counterfactual-official-open-2026-01-02",
        "session_date": "2026-01-02", "symbol": "2330",
        "counterfactual_open_replay": True,
        "source_signal_path": "/private/summary.json", "api_key": "must-not-publish",
    }
    payload = {"simulation_only": True, "production_order_possible": False}
    if surface == "signals":
        payload["rows"] = [{**source_row, "position": dict(source_row)}]
        sanitizer, collection = sanitize_tw_signals, "rows"
    elif surface == "positions":
        payload["rows"] = [dict(source_row)]
        sanitizer, collection = sanitize_tw_positions, "rows"
    else:
        collection = "positions" if surface == "status_positions" else "modes"
        payload[collection] = [dict(source_row)]
        sanitizer = sanitize_tw_status
    original = json.dumps(payload, sort_keys=True)
    public = sanitizer(payload)
    row = public[collection][0]
    assert row["replay_signal_origin"] == "current_model_counterfactual"
    if surface == "signals":
        assert row["position"]["replay_signal_origin"] == "current_model_counterfactual"
    assert not {"signal_id", "source_signal_path", "api_key"} & _keys(public)
    assert "must-not-publish" not in json.dumps(public)
    assert json.dumps(payload, sort_keys=True) == original


@pytest.mark.parametrize("overrides", [
    {"signal_id": "retained-original-signal"},
    {"signal_id": "tw_day_trade-counterfactual-official-open-2026-01-05"},
    {"counterfactual_open_replay": False},
    {"counterfactual_open_replay": None},
    {"signal_id": None},
])
def test_public_counterfactual_origin_does_not_relabel_retained_or_mismatched_signals(overrides):
    row = {"signal_id": "tw_day_trade-counterfactual-official-open-2026-01-02",
           "session_date": "2026-01-02", "counterfactual_open_replay": True, **overrides}
    payload = {"simulation_only": True, "production_order_possible": False, "rows": [row]}
    for sanitizer in (sanitize_tw_signals, sanitize_tw_positions):
        public_row = sanitizer(payload)["rows"][0]
        assert "replay_signal_origin" not in public_row
        assert "signal_id" not in public_row


def test_tw_signal_embedded_valuation_uses_public_position_boundary() -> None:
    public = sanitize_tw_signals({
        "simulation_only": True,
        "production_order_possible": False,
        "rows": [{"symbol": "2330", "filled_shares": 1000,
                  "position": {"contract": "signal_ledger_valuation_v1",
                               "symbol": "2330", "filled_shares": 1000,
                               "last_mark_price": 103.0,
                               "last_mark_quote_source": "shioaji:stock_snapshot",
                               "reconciled_total_net_pnl_twd": 2520.0,
                               "position_id": "private-position", "signal_id": "private-signal",
                               "api_key": "must-not-publish", "unknown_debug": "must-not-publish"}}],
    })
    position = public["rows"][0]["position"]
    assert position == {"contract": "signal_ledger_valuation_v1", "symbol": "2330",
                        "filled_shares": 1000, "last_mark_price": None,
                        "last_mark_quote_source": "shioaji:stock_snapshot",
                        "reconciled_total_net_pnl_twd": 2520.0,
                        "public_price_display": {
                            "contract": "public_quote_display_v2",
                            "withheld_fields": ["last_mark_price"],
                            "withheld_reasons": {"last_mark_price": "public_display_permission_unverified"},
                            "visible_fields": {},
                        }}


def test_official_open_assumption_flag_survives_public_projection_without_private_proof() -> None:
    public = sanitize_tw_signals({"simulation_only": True, "production_order_possible": False,
        "rows": [{"symbol": "5291", "filled_shares": 8000,
                  "historical_open_fallback_fill": True,
                  "historical_open_fallback_evidence": {"source_path": "/private/source"},
                  "position": {"symbol": "5291", "filled_shares": 8000,
                               "historical_open_fallback_fill": True,
                               "historical_open_fallback_evidence": {"source_path": "/private/source"}}}]})
    row = public["rows"][0]
    assert row["historical_open_fallback_fill"] is True
    assert row["position"]["historical_open_fallback_fill"] is True
    assert "historical_open_fallback_evidence" not in row
    assert "historical_open_fallback_evidence" not in row["position"]


def test_tw_signal_nested_scrub_keeps_security_rules_after_key_cache_hits() -> None:
    long_private_key = "x" * 129 + "_path"
    payload = {
        "simulation_only": True,
        "production_order_possible": False,
        "feature_drivers_by_signal": {
            "public-row": {
                "drivers": [{
                    "feature": "volume",
                    "api_key": "secret",
                    "private_key": "secret",
                    "source_path": "/private/file",
                    long_private_key: "/private/long-key",
                    "data_error": "private traceback",
                }],
            },
        },
    }
    first = sanitize_tw_signals(payload)
    second = sanitize_tw_signals(payload)
    assert first == second
    record = first["feature_drivers_by_signal"]["public-row"]["drivers"][0]
    assert record == {"feature": "volume", "data_error": "unavailable"}


def test_tw_event_projection_enforces_simulation_and_scrubs_ids() -> None:
    public = sanitize_tw_events(
        {
            "simulation_only": True,
            "production_order_possible": False,
            "scan_limit": 100_000,
            "scan_limit_reached": True,
            "source_rows_scanned": {"orders": 100_000, "fills": 4},
            "rows": [
                {
                    "order_id": "private-order",
                    "position_id": "private-position",
                    "symbol": "2330",
                    "price": float("nan"),
                }
            ],
        }
    )
    assert public["rows"] == [{"symbol": "2330", "price": None}]
    assert public["scan_limit_reached"] is True
    assert public["scan_limit"] == 100_000
    assert public["source_rows_scanned"] == {"orders": 100_000, "fills": 4}
    with pytest.raises(UnsafePublicDashboardPayload):
        sanitize_tw_events(
            {"simulation_only": False, "production_order_possible": False}
        )


def test_tw_position_projection_enforces_simulation_and_scrubs_ids() -> None:
    public = sanitize_tw_positions(
        {
            "simulation_only": True,
            "production_order_possible": False,
            "start_date": "2026-08-13",
            "end_date": "2026-08-14",
            "rows": [
                {
                    "position_id": "private-position",
                    "signal_id": "private-signal",
                    "session_date": "2026-08-13",
                    "symbol": "2330",
                    "entry_price": float("nan"),
                }
            ],
        }
    )
    assert public["start_date"] == "2026-08-13"
    assert public["end_date"] == "2026-08-14"
    assert public["rows"] == [
        {"session_date": "2026-08-13", "symbol": "2330", "entry_price": None}
    ]
    with pytest.raises(UnsafePublicDashboardPayload):
        sanitize_tw_positions(
            {"simulation_only": False, "production_order_possible": False}
        )


def test_tw_history_projection_and_range_query_are_bounded() -> None:
    public = sanitize_tw_history(
        {
            "simulation_only": True,
            "production_order_possible": False,
            "range": "1y",
            "start_date": "2026-08-13",
            "end_date": "2026-08-14",
            "available_start_date": "2026-08-13",
            "available_end_date": "2026-08-17",
            "curve_granularity": "1m",
            "expected_strategy_session_points_from_09_01": 270,
            "expected_stock_benchmark_session_points_including_09_00": 271,
            "expected_tx_day_session_points": 300,
            "return_basis": "selected_range_first_visible_mark",
            "cumulative_return_basis": "initial_capital_cumulative_total_equity",
            "period_return_basis": "selected_range_first_visible_mark",
            "range_summary": [
                {
                    "series_id": "benchmark_0050",
                    "series_type": "benchmark",
                    "baseline_kind": "first_visible_mark",
                    "baseline_equity_twd": 101.0,
                    "initial_capital_twd": 100.0,
                    "end_equity_twd": 101.25,
                    "range_net_pnl_twd": 0.25,
                    "return_pct": 0.25,
                    "cumulative_net_pnl_twd": 1.25,
                    "cumulative_return_pct": 1.25,
                    "period_return_pct": 0.25,
                    "point_count": 270,
                    "expected_points_per_session": 270,
                    "minute_coverage_ratio": 1.0,
                    "source_path": "/private/reference.parquet",
                }
            ],
            "history": [
                {
                    "series_id": "benchmark_0050",
                    "series_type": "benchmark",
                    "minute": "2026-08-14T01:00+00:00",
                    "return_pct": 1.25,
                    "source_path": "/private/reference.parquet",
                }
            ],
            "private": "drop",
        }
    )
    assert public["expected_strategy_session_points_from_09_01"] == 270
    assert public["expected_stock_benchmark_session_points_including_09_00"] == 271
    assert public["expected_tx_day_session_points"] == 300
    assert public["range"] == "1y"
    assert public["start_date"] == "2026-08-13"
    assert public["end_date"] == "2026-08-14"
    assert public["available_start_date"] == "2026-08-13"
    assert public["available_end_date"] == "2026-08-17"
    assert public["curve_granularity"] == "1m"
    assert public["return_basis"] == "selected_range_first_visible_mark"
    assert public["cumulative_return_basis"] == (
        "initial_capital_cumulative_total_equity"
    )
    assert public["period_return_basis"] == "selected_range_first_visible_mark"
    assert public["range_summary"] == [
        {
            "series_id": "benchmark_0050",
            "series_type": "benchmark",
            "baseline_kind": "first_visible_mark",
            "baseline_equity_twd": 101.0,
            "initial_capital_twd": 100.0,
            "end_equity_twd": 101.25,
            "range_net_pnl_twd": 0.25,
            "return_pct": 0.25,
            "cumulative_net_pnl_twd": 1.25,
            "cumulative_return_pct": 1.25,
            "period_return_pct": 0.25,
            "point_count": 270,
            "expected_points_per_session": 270,
            "minute_coverage_ratio": 1.0,
        }
    ]
    assert public["history"] == [
        {
            "series_id": "benchmark_0050",
            "series_type": "benchmark",
            "minute": "2026-08-14T01:00+00:00",
            "return_pct": 1.25,
        }
    ]
    assert PublicDashboardHandler._history_range_query("range=all") == "all"
    assert PublicDashboardHandler._tw_history_query(
        "range=all&start_date=2026-08-13&end_date=2026-08-14"
    ) == {
        "range_key": "all",
        "start_date": "2026-08-13",
        "end_date": "2026-08-14",
        "resolution": "sampled",
        "history_encoding": "minute_columns_v1",
    }
    assert PublicDashboardHandler._tw_history_query(
        "range=all&resolution=1m&encoding=v2"
    )["history_encoding"] == "minute_columns_v2"
    with pytest.raises(ValueError):
        PublicDashboardHandler._history_range_query("range=5y")
    with pytest.raises(ValueError):
        PublicDashboardHandler._tw_history_query(
            "range=all&start_date=2026-08-15&end_date=2026-08-14"
        )


def test_public_signal_query_accepts_dashboard_date_contract() -> None:
    normalized = PublicDashboardHandler._signal_query(
        "date=2026-08-13&mode=all&symbol=&status=all&offset=0&limit=250"
    )
    assert normalized == (
        "date=2026-08-13&mode=all&symbol=&status=all&offset=0&limit=250"
    )
    deep_signals = PublicDashboardHandler._signal_query(
        "date=2026-08-13&offset=1900000&limit=250"
    )
    assert "offset=1900000" in deep_signals
    with pytest.raises(ValueError):
        PublicDashboardHandler._signal_query("date=2026-08-13&offset=10000001")
    assert PublicDashboardHandler._date_query("date=2026-08-14") == "2026-08-14"
    with pytest.raises(ValueError):
        PublicDashboardHandler._date_query("date=2026-08-14&date=2026-08-13")

    events = PublicDashboardHandler._event_query(
        "date=2026-08-13&mode=all&symbol=&offset=250&limit=999"
    )
    assert events == "date=2026-08-13&mode=all&symbol=&offset=250&limit=250"
    deep_events = PublicDashboardHandler._event_query(
        "date=2026-08-13&offset=200000&limit=250"
    )
    assert "offset=200000" in deep_events
    with pytest.raises(ValueError):
        PublicDashboardHandler._event_query("date=2026-08-13&offset=10000001")
    ranged = PublicDashboardHandler._signal_query(
        "start_date=2026-08-13&end_date=2026-08-16&mode=all&status=all"
    )
    assert "start_date=2026-08-13" in ranged
    assert "end_date=2026-08-16" in ranged
    ranged_events = PublicDashboardHandler._event_query(
        "start_date=2026-08-13&end_date=2026-08-16"
    )
    assert "start_date=2026-08-13" in ranged_events
    assert "end_date=2026-08-16" in ranged_events
    with pytest.raises(ValueError):
        PublicDashboardHandler._signal_query(
            "start_date=2026-08-16&end_date=2026-08-13"
        )
    with pytest.raises(ValueError):
        PublicDashboardHandler._event_query("date=2026-08-13&unknown=true")


@pytest.mark.parametrize("normalize", [PublicDashboardHandler._signal_query, PublicDashboardHandler._event_query])
def test_detail_refresh_window_is_single_bounded_prefix(normalize) -> None:
    for size in (251, 300, 1000):
        assert f"limit={size}" in normalize(f"offset=0&limit={size}&window=1")
    assert "limit=250" in normalize("offset=0&limit=300")
    for query in ("offset=1&limit=300&window=1", "limit=1001&window=1",
                  "limit=250&window=1", "limit=300&window=0", "limit=300&window=1&window=1"):
        with pytest.raises(ValueError):
            normalize(query)


def test_signal_display_filter_is_strict_and_not_a_position_filter() -> None:
    query = ("date=2026-08-13&start_date=2026-08-13&end_date=2026-08-14"
             "&mode=all&symbol=&status=all&offset=0&limit=250&hide_zero_targets=1")
    normalized = PublicDashboardHandler._signal_query(query, allow_hide_zero_targets=True)
    assert "hide_zero_targets=1" in normalized
    assert "hide_zero_targets=0" in PublicDashboardHandler._signal_query(
        "hide_zero_targets=0", allow_hide_zero_targets=True,
    )
    for invalid in ("hide_zero_targets=true", "hide_zero_targets=", "hide_zero_targets=2",
                    "hide_zero_targets=1&hide_zero_targets=0"):
        with pytest.raises(InvalidPublicRequest):
            PublicDashboardHandler._signal_query(invalid, allow_hide_zero_targets=True)
    with pytest.raises(InvalidPublicRequest):
        PublicDashboardHandler._signal_query(query)
    for scope in ("all", "latest"):
        assert f"revision_scope={scope}" in PublicDashboardHandler._signal_query(
            query + f"&revision_scope={scope}", allow_hide_zero_targets=True)
    for invalid in ("revision_scope=old", "revision_scope=", "revision_scope=all&revision_scope=latest"):
        with pytest.raises(InvalidPublicRequest):
            PublicDashboardHandler._signal_query(invalid, allow_hide_zero_targets=True)
    with pytest.raises(InvalidPublicRequest):
        PublicDashboardHandler._signal_query("revision_scope=latest")


@pytest.mark.parametrize("product", ["tw-day-trade", "tw-overnight"])
def test_both_public_signal_routes_forward_zero_target_display_filter(monkeypatch, product):
    from scripts import serve_public_dashboards as public_server

    calls = []
    monkeypatch.setattr(public_server, "build_dashboard_signal_page",
                        lambda **kwargs: calls.append(kwargs) or {})
    monkeypatch.setattr(public_server, "sanitize_tw_signals", lambda payload, **kwargs: payload)
    handler = PublicDashboardHandler.__new__(PublicDashboardHandler)
    handler.server = SimpleNamespace(
        repo_root=Path("/test"), content_token=lambda *args: "revision",
        cached_local_json=lambda **kwargs: kwargs["builder"](),
        cached_paper_json=lambda _topic, **kwargs: kwargs["builder"](),
        public_quote_source=None, is_owner=False,
    )
    for value in ("1", "0"):
        handler._api_response(f"/{product}/api/signals", f"hide_zero_targets={value}")
        assert calls[-1]["hide_zero_targets"] is (value == "1")
    handler._api_response(f"/{product}/api/signals", "")
    assert calls[-1]["hide_zero_targets"] is False
    assert calls[-1]["revision_scope"] == "all"
    handler._api_response(f"/{product}/api/signals", "revision_scope=latest")
    assert calls[-1]["revision_scope"] == "latest"


def test_public_landing_exposes_live_safe_status_without_remote_assets() -> None:
    root = Path(__file__).resolve().parents[1] / "services" / "public_dashboards"
    html = (root / "index.html").read_text(encoding="utf-8")
    javascript = (root / "public.js").read_text(encoding="utf-8")
    assert 'src="dashboard-core.js?v=20"' in html
    assert 'src="public.js?v=17"' in html
    assert 'id="taifex-health"' in html
    assert 'id="tw-health"' in html
    assert 'id="shioaji-health"' in html
    assert 'id="finlab-health"' in html
    assert 'id="finmind-health"' in html
    assert 'id="tej-health"' in html
    assert 'id="openbb-health"' in html
    assert 'id="data-health"' in html
    assert 'id="traffic-health"' in html
    assert "http://" not in html and "https://" not in html
    assert 'fetchJson("api/overview")' in javascript
    assert "taifex/api/status" not in javascript
    assert "tw-day-trade/api/status" not in javascript
    assert "shioaji/api/status" not in javascript
    assert 'waiting: "等待資料／排程"' in javascript
    assert "renderOpenbb(data.openbb || {})" in javascript
    assert "renderFinlab(data.finlab || {})" in javascript
    assert "renderFinmind(data.finmind || {})" in javascript
    assert "renderTej(data.tej || {})" in javascript
    assert "renderDataMonitor(data.data_monitor || {})" in javascript
    assert "renderTraffic(data.traffic || {})" in javascript
    assert "textContent" in javascript
    assert "Dashboard.formatAge" in javascript


def test_public_overview_and_tw_summary_exclude_large_ledgers() -> None:
    tw = {
        "health": "active",
        "source_age_seconds": 1.5,
        "session_date": "2026-08-13",
        "modes": [{"market": "tw"}, {"market": "tw_cash"}],
        "execution_records": {"executed_count": 2, "mode_count": 2},
        "current_trading_universe": {"status": "ready", "listed_count": 2311,
                                     "halted_count": 8, "trading_count": 2303,
                                     "observed_at_taipei": "2026-10-13T10:10:25+08:00"},
        "positions": [
            {"signed_shares": 1000, "valuation_stale": True},
            {"signed_shares": 0, "valuation_stale": False},
        ],
        "marks": [{"large": "payload"}],
        "orders": [{"large": "payload"}],
    }
    summary = summarize_tw_status(tw)
    assert summary["open_position_count"] == 1
    assert summary["stale_position_count"] == 1
    assert summary["execution_records"] == {"executed_count": 2, "mode_count": 2}
    assert summary["current_trading_universe"] == tw["current_trading_universe"]
    assert not ({"positions", "marks", "orders"} & set(summary))

    overview = build_public_overview(
        {
            "health": "active",
            "source_age_seconds": 1,
            "strategy_counts": {"live_ideal": 53},
            "market": {"book_coverage_ratio": 0.9},
        },
        tw,
        {
            "health": "waiting",
            "traffic": {"used_ratio": 0.8, "safe_remaining_bytes": 123},
            "backfill": {
                "completed_contracts": 7,
                "inventory_contracts": 743,
                "progress_ratio": 0.25,
            },
            "pipeline_summary": {"total": 8},
        },
        {
            "health": "active",
            "snapshot_state": "stale",
            "source_age_seconds": 3000,
            "archive": {
                "completion_percent": 72.5,
                "accepted_tasks": 72,
                "total_tasks": 100,
                "success_rows": 1234,
            },
        },
        {},
        {
            "windows": {
                "1m": {
                    "requests": 41,
                    "requests_per_second": 2.5,
                    "latency_p95_ms": 8.0,
                }
            },
            "connections": {"in_flight": 3, "peak_in_flight": 57},
        },
    )
    assert overview["taifex"]["live_strategies"] == 53
    assert overview["tw"] == {
        "health": "active",
        "source_age_seconds": 1.5,
        "modes": 2,
        "open_positions": 1,
    }
    assert overview["shioaji"]["pipeline_total"] == 8
    assert overview["openbb"] == {
        "health": "active",
        "snapshot_state": "stale",
        "source_age_seconds": 3000,
        "completion_percent": 72.5,
        "accepted_tasks": 72,
        "total_tasks": 100,
        "success_rows": 1234,
    }
    assert overview["traffic"] == {
        "requests_1m": 41,
        "requests_per_second_1m": 2.5,
        "latency_p95_ms_1m": 8.0,
        "in_flight": 3,
        "peak_in_flight": 57,
    }
    encoded = json.dumps(overview)
    assert '"marks"' not in encoded
    assert '"orders"' not in encoded
    assert '"positions": [' not in encoded


def test_compact_tw_overview_reads_atomic_status_and_current_failed_gate(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "status.json").write_text(
        json.dumps(
            {
                "health": "waiting",
                "updated_at": "2026-09-01T01:00:00+00:00",
                "simulation_only": True,
                "production_order_possible": False,
                "modes": {
                    "a": {
                        "open_position_count": 2,
                        "entry_requested_shares": 10_000,
                        "entry_filled_shares": 1_000,
                        "entry_fill_outcome": "partial",
                    },
                    "b": {"open_position_count": 0, "stale_position_count": 1},
                },
                "private_path": "/private/state.json",
            }
        ),
        encoding="utf-8",
    )
    gate = tmp_path / "opening-gate.json"
    gate.write_text(
        json.dumps({"session_date": "2026-09-01", "status": "failed"}),
        encoding="utf-8",
    )

    payload = build_compact_tw_overview_status(
        state_dir,
        opening_gate_path=gate,
        now=datetime.fromisoformat("2026-09-01T01:00:10+00:00"),
    )

    assert payload["health"] == "degraded"
    assert payload["source_age_seconds"] == 10.0
    assert payload["simulation_only"] is True
    assert payload["production_order_possible"] is False
    assert payload["modes"] == [
        {"market": "a", "open_position_count": 2, "stale_position_count": 0},
        {"market": "b", "open_position_count": 0, "stale_position_count": 1},
    ]
    assert payload["operational_issue_modes"] == 2
    assert "private_path" not in payload


def test_compact_overnight_waiting_does_not_treat_scheduled_unfilled_entry_as_error(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "overnight"
    state_dir.mkdir()
    (state_dir / "status.json").write_text(
        json.dumps(
            {
                "health": "waiting",
                "updated_at": "2026-09-01T01:00:00+00:00",
                "simulation_only": True,
                "production_order_possible": False,
                "modes": {
                    "overnight": {
                        "product": "tw_overnight",
                        "open_position_count": 0,
                        "entry_requested_shares": 10_000,
                        "entry_filled_shares": 0,
                        "entry_fill_outcome": "close_auction_fill_unproven",
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    payload = build_compact_tw_overview_status(
        state_dir,
        opening_gate_path=tmp_path / "missing-gate.json",
        now=datetime.fromisoformat("2026-09-01T01:00:10+00:00"),
    )

    assert payload["health"] == "waiting"
    assert payload["operational_issue_modes"] == 0


def test_compact_tw_overview_uses_only_matching_engine_heartbeat(
    tmp_path: Path,
) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "status.json").write_text(
        json.dumps(
            {
                "health": "waiting",
                "updated_at": "2026-09-01T01:00:00+00:00",
                "state_revision": 7,
                "engine_run_id": "engine-one",
                "simulation_only": True,
                "production_order_possible": False,
            }
        ),
        encoding="utf-8",
    )
    receipt = {
        "schema_version": 1,
        "state_revision": 7,
        "engine_run_id": "engine-one",
        "published_at": "2026-09-01T01:00:00+00:00",
        "heartbeat_at": "2026-09-01T01:00:44+00:00",
    }
    sync_path = state_dir / "service_sync.json"
    sync_path.write_text(json.dumps(receipt), encoding="utf-8")
    observed = datetime.fromisoformat("2026-09-01T01:00:45+00:00")

    current = build_compact_tw_overview_status(
        state_dir, opening_gate_path=tmp_path / "missing-gate.json", now=observed
    )
    assert current["health"] == "waiting"
    assert current["source_age_seconds"] == 1.0
    assert current["source_commit_age_seconds"] == 45.0

    receipt["engine_run_id"] = "different-run"
    sync_path.write_text(json.dumps(receipt), encoding="utf-8")
    mismatched = build_compact_tw_overview_status(
        state_dir, opening_gate_path=tmp_path / "missing-gate.json", now=observed
    )
    assert mismatched["health"] == "stale"


def test_compact_tw_overview_fails_closed_on_unsafe_receipt(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    (state_dir / "status.json").write_text(
        json.dumps(
            {
                "updated_at": "2026-09-01T01:00:00+00:00",
                "simulation_only": True,
                "production_order_possible": True,
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(UnsafePublicDashboardPayload):
        build_compact_tw_overview_status(state_dir)


def test_day_trade_clock_ends_at_auction_without_overnight_contract_details() -> None:
    root = Path(__file__).resolve().parents[1] / "services" / "tw_day_trade_dashboard"
    html = (root / "index.html").read_text(encoding="utf-8")
    javascript = (root / "app.js").read_text(encoding="utf-8")
    panel = html.split('<article class="panel timeline-panel">', 1)[1].split("</article>", 1)[0]
    timeline = panel.split('<ol class="timeline">', 1)[1].split("</ol>", 1)[0]

    assert re.findall(r"<time>([^<]+)</time>", timeline) == [
        "09:00", "盤中", "13:20", "13:24", "13:25", "13:30",
    ]
    closing_step = re.search(r"<li><time>13:30</time>.*?</li>", timeline, re.DOTALL)
    assert closing_step is not None
    # Closing capacity was explicitly removed from the paper contract. Price
    # provenance and deliverability still govern whether a position can close.
    # Assert those requirements in the closing step, not obsolete generic copy.
    for requirement in (
        "收盤價不限容量紙上平倉",
        "有效的當日官方收盤",
        "非試撮收盤價格",
        "不限制成交量",
        "缺收盤價",
        "停牌",
        "未交付",
        "仍顯示未平倉",
        "不是券商成交回報",
    ):
        assert requirement in closing_step.group(0)
    assert '<template id="overnight-source-contract"><dl class="source-list">' in panel
    assert 'sourceFooter.append(sourceTemplate.content.cloneNode(true))' in javascript
    assert 'id="execution-source-contract"' in html.split('<section id="price-sources"')[1]
    assert "if (!IS_OVERNIGHT) return;" in javascript


def test_tw_price_source_disclosures_are_the_last_page_section_and_shared() -> None:
    root = Path(__file__).resolve().parents[1] / "services" / "tw_day_trade_dashboard"
    html = (root / "index.html").read_text(encoding="utf-8")
    javascript = (root / "app.js").read_text(encoding="utf-8")
    detail = (root / "detail-components.js").read_text(encoding="utf-8")
    main = html.split('<main id="main-content">')[1].split("</main>")[0]
    footer = main.split('<section id="price-sources"')[1]
    assert 'id="quote-display-notice"' in footer
    assert 'id="quote-display-notice"' not in main.split('<section id="price-sources"')[0]
    assert footer.rstrip().endswith("</section>")
    assert 'id="price-source-list"' in footer and 'id="price-reference-list"' in footer
    shared = (root.parent / "public_dashboards/dashboard-core.js").read_text(encoding="utf-8")
    assert "detailComponents.priceSources(" in javascript
    assert 'data-reference-key' in detail and 'data-disclosure-key="quote/' in detail
    assert "disclosures.restore(node)" in shared
    renderers = detail.split('function positionRow(row)')[1]
    assert 'dailyReference(row)' not in renderers
    assert 'entry_price_source' not in renderers
    assert 'priceDistanceText' in renderers and 'renderPriceSources' in javascript


def test_public_pages_keep_only_valid_broker_first_disclosure_fields():
    from stockagent.live.tw_day_trade_broker_first import CONTRACT

    counts = {"contract": CONTRACT, "status": "partial_broker_report_by_deadline", "phase": "entry",
              "requested_shares": 3000, "broker_confirmed_shares": 1000, "late_broker_shares": 0,
              "unknown_receipt_clock_shares": 0, "unresolved_broker_order_shares": 2000,
              "unpriced_shares": 0, "paper_fallback_shares": 2000, "paper_fallback_basis": "local_paper"}
    raw = counts | {"account_id": "private-account", "broker_average_price": "111.9",
                    "receipt_ids": ["private-deal"], "source_path": "/private/close.parquet"}
    row = {"market": "paper", "symbol": "2330", "session_date": "2026-11-19", "broker_first_execution": raw}
    envelope = {"simulation_only": True, "production_order_possible": False,
                "rows": [row | {"position": row}]}
    signals = sanitize_tw_signals(envelope)["rows"][0]
    assert signals["broker_first_execution"] == signals["position"]["broker_first_execution"] == counts
    assert sanitize_tw_positions(envelope)["rows"][0]["broker_first_execution"] == counts
    bad = row | {"broker_first_execution": raw | {"paper_fallback_shares": 3000}}
    assert "broker_first_execution" not in sanitize_tw_positions(envelope | {"rows": [bad]})["rows"][0]


def test_public_pages_share_visual_tokens() -> None:
    from stockagent.live.dashboard_access import project_html

    root = Path(__file__).resolve().parents[1] / "services"
    shared = (root / "public_dashboards" / "dashboard-core.css").read_text(
        encoding="utf-8"
    )
    responsive = (root / "public_dashboards" / "dashboard-responsive.css").read_text(
        encoding="utf-8"
    )
    assert "--dashboard-cyan" in shared
    assert "content-visibility: auto" in shared
    assert ".dashboard-nav-toggle" in responsive
    assert "table.dashboard-responsive-table" in responsive
    assert "--dashboard-font-family" in responsive
    assert '"Microsoft JhengHei"' in responsive
    assert "body details > summary {\n  min-block-size: 24px;\n}" in responsive
    pages = {
        "public_dashboards/index.html": "overview",
        "taifex_dashboard/index.html": "taifex",
        "tw_day_trade_dashboard/index.html": "tw-day-trade",
        "shioaji_api_dashboard/index.html": "shioaji",
        "finlab_dashboard/index.html": "finlab",
        "finmind_dashboard/index.html": "finmind",
        "tej_dashboard/index.html": "tej",
        "openbb_archive_dashboard/index.html": "openbb",
        "data_monitor_dashboard/index.html": "data-monitor",
        "training_dashboard/index.html": "training",
        "traffic_dashboard/index.html": "traffic",
    }
    core_sha = hashlib.sha256((root / "public_dashboards" / "dashboard-core.js").read_bytes()).hexdigest()
    for relative, dashboard_id in pages.items():
        html = (root / relative).read_text(encoding="utf-8")
        core_version = 7 if "quote-display-notice" in html else 6
        assert f"dashboard-core.css?v={core_version}" in html
        assert "dashboard-responsive.css?v=12" in html
        assert f'data-dashboard-nav="{dashboard_id}"' in html
        core_scripts = list(re.finditer(r'<script src="(?:\.\./)?dashboard-core\.js\?v=([A-Za-z0-9_.-]+)" defer>', html))
        assert len(core_scripts) == 1, relative
        if dashboard_id == "tw-day-trade":
            # The standalone engine also serves this shell without the gateway
            # substitution. Its embedded content key must match on disk.
            assert core_scripts[0].group(1) == core_sha[:12]
        rendered = project_html(html.encode("utf-8"), core_version="core-" + core_sha).decode("utf-8")
        assert f'dashboard-core.js?v=core-{core_sha}" defer' in rendered
        assert core_scripts[0].start() < html.index(
            "app.js" if relative != "public_dashboards/index.html" else "public.js"
        )
        assert '<meta name="theme-color" content="#071019">' in html
    time_axis_versions = {
        "taifex_dashboard/index.html": 4,
        "openbb_archive_dashboard/index.html": 3,
    }
    for relative, version in time_axis_versions.items():
        html = (root / relative).read_text(encoding="utf-8")
        assert f'src="../time-axis.js?v={version}"' in html
    tw_html = (root / "tw_day_trade_dashboard/index.html").read_text(encoding="utf-8")
    assert 'src="../vendor/uplot/uPlot.iife.min.js?v=1.6.32"' in tw_html
    chart_sha = hashlib.sha256((root / "tw_day_trade_dashboard" / "chart-renderer.js").read_bytes()).hexdigest()
    assert f'src="chart-renderer.js?v={chart_sha[:12]}"' in tw_html
    assert "https://" not in tw_html and "http://" not in tw_html

    shared_javascript = (root / "public_dashboards" / "dashboard-core.js").read_text(
        encoding="utf-8"
    )
    assert "Public dashboard requests must stay on the same origin" in shared_javascript
    assert 'credentials: "same-origin"' in shared_javascript
    assert "upstreamSignal?.addEventListener" in shared_javascript
    assert "scheduleRefresh" in shared_javascript
    assert "escapeHtml" in shared_javascript
    assert "setTrustedHtml" in shared_javascript
    assert "createLatestRequest" in shared_javascript
    assert "readJsonResponse" in shared_javascript
    assert "validateJsonRoot" in shared_javascript
    assert "expectedRoot" in shared_javascript
    assert "NAV_ITEMS" in shared_javascript
    assert "enhanceResponsiveTables" in shared_javascript
    assert "performanceHistorySnapshot" in shared_javascript
    assert "clearPerformanceHistory" in shared_javascript
    assert "PERFORMANCE_HISTORY_LIMIT = 256" in shared_javascript
    assert "private=secret" not in shared_javascript

    for relative in (
        "public_dashboards/public.js",
        "taifex_dashboard/app.js",
        "tw_day_trade_dashboard/app.js",
        "shioaji_api_dashboard/app.js",
        "openbb_archive_dashboard/app.js",
        "data_monitor_dashboard/app.js",
    ):
        javascript = (root / relative).read_text(encoding="utf-8")
        assert "window.StockAgentDashboard" in javascript
        assert "createFetch" in javascript or "createJsonFetcher" in javascript
    traffic_javascript = (root / "traffic_dashboard" / "app.js").read_text(
        encoding="utf-8"
    )
    assert "FETCH_TIMEOUT_MS = 5000" in traffic_javascript
    assert "Dashboard.fetchWithTimeout" in traffic_javascript
    assert "Dashboard.performanceHistorySnapshot()" in traffic_javascript
    assert "function renderBrowserPerformance" in traffic_javascript
    assert '$("cache-resident")' in traffic_javascript
    traffic_html = (root / "traffic_dashboard" / "index.html").read_text(
        encoding="utf-8"
    )
    assert 'id="cache-resident"' in traffic_html
    assert 'id="browser-action-rows"' in traffic_html
    assert 'id="browser-page-filter"' in traffic_html
    assert "不上傳" in traffic_html
    assert 'href="performance.css?v=4"' in traffic_html
    assert 'src="app.js?v=13"' in traffic_html
    assert 'id="history-range"' in traffic_html
    assert 'id="history-phase-rows"' in traffic_html
    assert 'id="history-route-rows"' in traffic_html
    assert "function refreshHistory" in traffic_javascript
    browser_audit = (
        Path(__file__).resolve().parents[1]
        / "scripts/audit_public_dashboards_browser.mjs"
    ).read_text(encoding="utf-8")
    assert "traffic-history-${width}x${height}.png" in browser_audit
    assert "persistent history panel deadline" in browser_audit
    assert '<option value="render">資料整理與繪圖</option>' in traffic_html

    tw_javascript = (root / "tw_day_trade_dashboard" / "app.js").read_text(
        encoding="utf-8"
    )
    tw_chart_javascript = (
        root / "tw_day_trade_dashboard" / "chart-renderer.js"
    ).read_text(encoding="utf-8")
    tw_html = (root / "tw_day_trade_dashboard" / "index.html").read_text(
        encoding="utf-8"
    )
    tw_styles = (root / "tw_day_trade_dashboard" / "styles.css").read_text(
        encoding="utf-8"
    )
    assert re.search(r"\bREFRESH_MS\b", tw_javascript) is None
    assert "signalLoadError" in tw_javascript
    assert "alert.textContent = `訊號分頁" not in tw_javascript
    assert 'id="benchmark-cards"' in tw_html
    assert "function renderBenchmarks" in tw_javascript
    assert "timeAxis.buildTimeAxis" not in tw_javascript
    assert "new global.uPlot(options, plotData, host)" in tw_chart_javascript
    assert "function tickPlan(minutes, maximumTicks = 10)" in tw_chart_javascript
    assert "selectedMinuteMask" in tw_chart_javascript
    assert 'id="detail-start-date" type="date"' in tw_html
    assert 'id="detail-end-date" type="date"' in tw_html
    assert 'id="equity-start-date"' not in tw_html
    assert "rangeSummaryFor" in tw_javascript
    assert "Dashboard.setTrustedHtml" in tw_javascript
    assert ".innerHTML =" not in tw_javascript + tw_chart_javascript
    assert "renderOverview(snapshot);" in tw_javascript
    assert "renderModes(snapshot);" in tw_javascript
    assert "renderBenchmarks(snapshot);" in tw_javascript
    assert "換月價差只補入／提回現金" in tw_javascript
    assert ".benchmark-grid" in tw_styles
    assert ".compact-table{table-layout:fixed;white-space:normal}" in tw_styles

    openbb_javascript = (root / "openbb_archive_dashboard" / "app.js").read_text(
        encoding="utf-8"
    )
    assert "Dashboard.createLatestRequest()" in openbb_javascript
    assert "requestedRange !== range" in openbb_javascript

    taifex_javascript = (root / "taifex_dashboard" / "app.js").read_text(
        encoding="utf-8"
    )
    assert "Dashboard.createLatestRequest()" in taifex_javascript
    assert "requestedRange !== selectedTimeRange" in taifex_javascript
    assert ".overview-kpis{grid-template-columns:repeat(6,minmax(0,1fr))}" in tw_styles
    assert ".legend .legend-toggle" in tw_styles
    assert ".legend-toggle.is-hidden" in tw_styles
    assert "open_net_liquidation_pnl_twd" in tw_javascript
    assert "reconciled_total_net_pnl_twd" in tw_javascript
    assert 'historical_session_complete: "歷史交易日已完成"' in tw_javascript
    assert "maximumSignificantDigits" not in tw_javascript
    assert "@media(max-width:700px)" in tw_styles
    assert ".date-range-picker" in tw_styles
    for dashboard in ("tw_day_trade_dashboard", "shioaji_api_dashboard"):
        javascript = (root / dashboard / "app.js").read_text(encoding="utf-8")
        assert "style=" not in javascript
        assert ".style." not in javascript


def test_public_pages_have_valid_accessible_static_shells() -> None:
    root = Path(__file__).resolve().parents[1] / "services"
    pages = (
        "public_dashboards/index.html",
        "taifex_dashboard/index.html",
        "tw_day_trade_dashboard/index.html",
        "shioaji_api_dashboard/index.html",
        "finlab_dashboard/index.html",
        "finmind_dashboard/index.html",
        "openbb_archive_dashboard/index.html",
        "data_monitor_dashboard/index.html",
        "traffic_dashboard/index.html",
    )
    for relative in pages:
        html = (root / relative).read_text(encoding="utf-8")
        ids = re.findall(r'\bid="([^"]+)"', html)
        assert len(ids) == len(set(ids)), f"duplicate id in {relative}"
        assert len(re.findall(r"<main\b", html)) == 1
        assert len(re.findall(r"<h1\b", html)) == 1
        assert " style=" not in html
        assert re.search(r"\son(?:click|load|error|change|input)=", html) is None
        assert re.search(r"<script(?![^>]*\bsrc=)", html) is None
        skip_target = re.search(r'class="skip-link" href="#([^"]+)"', html)
        assert skip_target is not None
        assert skip_target.group(1) in ids


def _test_server(*, audience: str = "owner") -> PublicDashboardServer:
    root = Path(__file__).resolve().parents[1]
    return PublicDashboardServer(
        ("127.0.0.1", 0),
        public_static_root=root / "services/public_dashboards",
        taifex_static_root=root / "services/taifex_dashboard",
        tw_static_root=root / "services/tw_day_trade_dashboard",
        shioaji_static_root=root / "services/shioaji_api_dashboard",
        openbb_static_root=root / "services/openbb_archive_dashboard",
        data_monitor_static_root=root / "services/data_monitor_dashboard",
        traffic_static_root=root / "services/traffic_dashboard",
        repo_root=root,
        taifex_upstream="http://127.0.0.1:1",
        tw_upstream="http://127.0.0.1:1",
        audience=audience,
    )


def test_paper_read_retry_waits_for_commit_metadata_without_building_a_payload(monkeypatch, tmp_path):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from scripts import serve_public_dashboards as module

    clock = [0.0]
    attempts = []

    @contextmanager
    def guard(root):
        assert root == tmp_path
        attempts.append(clock[0])
        if len(attempts) < 4:
            raise module.PaperReadChanged("writer has not published its marker")
        yield

    monkeypatch.setattr(module, "committed_paper_read_guard", guard)
    monkeypatch.setattr(module, "time", SimpleNamespace(
        monotonic=lambda: clock[0], sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds)))
    assert PublicDashboardServer._wait_for_paper_commit(tmp_path)
    assert attempts == pytest.approx([0.0, 0.02, 0.04, 0.06])


def test_paper_read_retry_exhaustion_is_bounded_and_not_a_commit_acceptance(monkeypatch, tmp_path):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from scripts import serve_public_dashboards as module

    clock = [0.0]
    @contextmanager
    def guard(_root):
        raise module.PaperReadChanged("inconsistent marker")
        yield  # pragma: no cover

    monkeypatch.setattr(module, "committed_paper_read_guard", guard)
    monkeypatch.setattr(module, "time", SimpleNamespace(
        monotonic=lambda: clock[0], sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds)))
    assert not PublicDashboardServer._wait_for_paper_commit(tmp_path)
    assert clock[0] == pytest.approx(0.75)


def test_paper_detail_retry_rebuilds_only_after_a_stable_fence(monkeypatch):
    from contextlib import contextmanager
    from scripts import serve_public_dashboards as module

    server = _test_server()
    guards, waits, builds = [], [], []
    @contextmanager
    def guard(_root):
        guards.append(1)
        if len(guards) == 1:
            raise module.PaperReadChanged("commit pending")
        yield

    monkeypatch.setattr(module, "committed_paper_read_guard", guard)
    # Exercise the legacy/unsupported fallback explicitly. The host repository
    # can now contain a valid durable commit eligible for the as-of reader.
    from stockagent.live import tw_day_trade_service_sync as sync
    @contextmanager
    def legacy(_root, **_kwargs):
        yield None
    monkeypatch.setattr(sync, "captured_paper_read_guard", legacy)
    monkeypatch.setattr(server, "content_token", lambda *args, **kwargs: "one-source")
    monkeypatch.setattr(server, "_wait_for_paper_commit", lambda root: waits.append(root))
    def builder():
        builds.append(1)
        return {"rows": [], "verified": True}
    try:
        response = server.cached_paper_json("tw", source_token="one-source", builder=builder,
            cache_key="scope:one-source", ttl_seconds=1, cache_control="no-store")
        assert json.loads(response.body)["verified"] is True
        assert len(guards) == 2 and len(waits) == 1 and len(builds) == 1
    finally:
        server.server_close()


def test_detail_page_read_revision_is_independent_of_offset_but_changes_with_source(monkeypatch):
    from contextlib import contextmanager
    from scripts import serve_public_dashboards as module
    from stockagent.live import tw_day_trade_service_sync as sync

    @contextmanager
    def legacy(_root, **_kwargs):
        yield None

    @contextmanager
    def stable(_root):
        yield

    source = "source-a"
    monkeypatch.setattr(sync, "captured_paper_read_guard", legacy)
    monkeypatch.setattr(module, "committed_paper_read_guard", stable)
    server = _test_server()
    monkeypatch.setattr(server, "content_token", lambda *_args, **_kwargs: source)

    def page(offset):
        response = server.cached_paper_json("tw", source_token=source, builder=lambda: {"rows": []},
            cache_key=f"tw-events:offset={offset}:{source}", ttl_seconds=1, cache_control="no-store")
        return json.loads(response.body)["detail_read_revision"]

    try:
        before = page(0)
        assert len(before) == 64 and int(before, 16)
        assert page(250) == before
        source = "source-b"
        assert page(250) != before
    finally:
        server.server_close()


def test_event_pages_fence_financial_sources_instead_of_operational_heartbeat(monkeypatch, tmp_path):
    from contextlib import contextmanager
    from stockagent.live import paper_mode_commit, tw_day_trade_service_sync as sync

    receipt = {"engine_run_id": "engine", "state_revision": 100, "content_revision": 19,
               "journal_generations": {"orders.jsonl": [1, 2, 30, 4, 5], "fills.jsonl": None}}

    @contextmanager
    def captured(_root, **_kwargs):
        yield receipt.copy()

    monkeypatch.setattr(sync, "captured_paper_read_guard", captured)
    monkeypatch.setattr(sync, "validate_captured_paper_read", lambda: None)
    server = _test_server()
    monkeypatch.setattr(server, "repo_root", tmp_path)
    ledger = tmp_path / "artifacts/live/tw_day_trade_simulation"
    ledger.mkdir(parents=True)

    def page(offset):
        return json.loads(server.cached_paper_json("tw", source_token="source",
            builder=lambda: {"rows": [], "session_dates": ["2026-11-30"]},
            journal_names=("orders.jsonl", "fills.jsonl"),
            cache_key=f"tw-events:offset={offset}:source", ttl_seconds=1, cache_control="no-store").body)

    try:
        first = page(0)
        receipt.update(state_revision=101, projection_generations={"state.json": [1, 3]}, durability_ack={"test": 101})
        second = page(100)
        assert first["paper_view"]["state_revision"] != second["paper_view"]["state_revision"]
        assert first["detail_read_revision"] == second["detail_read_revision"]
        receipt["journal_generations"] = {**receipt["journal_generations"], "fills.jsonl": [1, 2, 40, 4, 5]}
        third = page(200)
        assert third["detail_read_revision"] != second["detail_read_revision"]
        (ledger / paper_mode_commit.RECOGNIZED).write_text("{}")
        fourth = page(300)
        assert fourth["detail_read_revision"] != third["detail_read_revision"]
        receipt["content_revision"] += 1
        assert page(400)["detail_read_revision"] != fourth["detail_read_revision"]
    finally:
        server.server_close()


def test_paper_detail_recaptures_only_known_journal_projection_races(monkeypatch):
    from contextlib import contextmanager
    from scripts import serve_public_dashboards as module
    from stockagent.live import tw_day_trade_service_sync as sync

    server = _test_server()
    captures, waits = [], []
    @contextmanager
    def captured(_root, **_kwargs):
        captures.append(1)
        if len(captures) == 1:
            raise module.PaperJournalProjectionChanged("journal head changed during read")
        yield None

    @contextmanager
    def stable(_root):
        yield

    monkeypatch.setattr(sync, "captured_paper_read_guard", captured)
    monkeypatch.setattr(module, "committed_paper_read_guard", stable)
    monkeypatch.setattr(server, "content_token", lambda *args, **kwargs: "same-scope")
    monkeypatch.setattr(server, "_wait_for_paper_commit", lambda root: waits.append(root))
    try:
        response = server.cached_paper_json("tw", source_token="same-scope",
            builder=lambda: {"verified": True}, cache_key="proof:same-scope",
            ttl_seconds=1, cache_control="no-store")
        assert json.loads(response.body)["verified"] is True
        assert len(captures) == 2 and len(waits) == 1
    finally:
        server.server_close()


def _stub_overview_sources(server, monkeypatch, *, failed=None, blocked=None):
    from scripts import serve_public_dashboards as public_module

    payload = {
        "health": "active", "state": "running", "modes": [{"id": "paper"}],
        "archive": {"accepted_tasks": 17, "total_tasks": 20},
        "summary": {"registered_items": 9},
        "catalog": {"tables": 3, "fields": 4},
        "workload": {"exported_rows": 5},
        "acquisition": {"complete_session_day_tasks": 6, "total_session_day_tasks": 8},
    }

    def source(name):
        if name == "taifex" and blocked:
            blocked.wait(5)
        if name == failed:
            raise OSError("Bearer PRIVATE_SECRET /private/account/source.json")
        return payload.copy()

    def response(name):
        return public_module._prepared(
            json.dumps(source(name)).encode(), content_type="application/json",
            cache_control="no-store",
        )

    monkeypatch.setattr(server, "cached_json", lambda **kwargs: response("taifex"))
    monkeypatch.setattr(server, "cached_local_json", lambda **kwargs:
                        response("tw" if kwargs["cache_key"].startswith("tw-") else "overnight"))
    monkeypatch.setattr(server, "shioaji_status", lambda: response("shioaji"))
    monkeypatch.setattr(server, "openbb_status", lambda: response("openbb"))
    monkeypatch.setattr(server, "data_monitor_status", lambda **kwargs: response("data_monitor"))
    monkeypatch.setattr(public_module, "build_finmind_public_status", lambda root: source("finmind"))
    monkeypatch.setattr(public_module, "build_tej_public_status", lambda root: source("tej"))


@pytest.mark.parametrize("failed", ["taifex", "tw", "overnight", "shioaji", "openbb",
                                   "data_monitor", "finmind", "tej"])
def test_overview_source_failure_isolated_unknown_not_zero_and_no_secrets(monkeypatch, failed):
    server = _test_server()
    try:
        _stub_overview_sources(server, monkeypatch, failed=failed)
        result = server.public_overview()
        assert result["unavailable_sources"] == [failed]
        card = result[failed]
        assert card.get("state" if failed == "tej" else "health") == "unavailable"
        assert all(value is None for key, value in card.items() if key not in {"health", "state"})
        for name in ["taifex", "tw", "overnight", "shioaji", "openbb", "data_monitor", "finmind"]:
            if name != failed:
                assert result[name]["health"] == "active"
        if failed != "openbb":
            assert result["openbb"]["accepted_tasks"] == 17
        public = json.dumps(result)
        assert "PRIVATE_SECRET" not in public and "/private" not in public and "Bearer" not in public
    finally:
        server.server_close()


def test_overview_peer_deadline_does_not_wait_for_executor_cleanup(monkeypatch):
    from scripts import serve_public_dashboards as public_module

    server = _test_server()
    release = threading.Event()
    try:
        _stub_overview_sources(server, monkeypatch, blocked=release)
        monkeypatch.setattr(public_module, "OVERVIEW_PEER_WAIT_SECONDS", 0.05)
        started = time.monotonic()
        result = server.public_overview()
        assert time.monotonic() - started < 1.0
        assert result["unavailable_sources"] == ["taifex"]
        assert result["openbb"]["accepted_tasks"] == 17
        assert result["taifex"]["live_strategies"] is None
    finally:
        release.set()
        server.server_close()


def test_provider_waiting_publication_filter_matches_shared_operation_state():
    query = PublicDashboardHandler._provider_query("name=FinMind&state=waiting_publication")
    assert query["operation"] == "waiting_publication"


def test_shioaji_status_reuses_recent_read_only_snapshot_and_falls_back(
    tmp_path: Path, monkeypatch,
) -> None:
    from scripts import serve_public_dashboards as public_module

    snapshot = tmp_path / "artifacts/live/data_monitor/shioaji_status.json"
    payload = {
        "dashboard_schema_version": 5,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "health": "degraded",
        "read_only": True,
        "simulation_only": True,
        "production_order_possible": False,
        "pipelines": [{"id": "futures_history", "status": "waiting"}],
    }
    snapshot_service._atomic_json(snapshot, payload, compact=True, strict_json=True)
    server = _test_server()
    server.repo_root = tmp_path
    called = []
    monkeypatch.setattr(
        public_module, "build_shioaji_public_status",
        lambda _root: called.append(True) or {**payload, "health": "fallback"},
    )
    try:
        assert json.loads(server.shioaji_status().body)["health"] == "degraded"
        assert called == []
        assert json.loads(server.shioaji_status().body)["health"] == "degraded"
        assert called == []

        snapshot_service._atomic_json(
            snapshot,
            {**payload, "generated_at_utc": (
                datetime.now(UTC) - timedelta(minutes=2)
            ).isoformat()},
            compact=True, strict_json=True,
        )
        assert json.loads(server.shioaji_status().body)["health"] == "fallback"
        assert called == [True]
    finally:
        server.server_close()


def test_shioaji_snapshot_rejects_unsafe_or_nonfinite_projection(
    tmp_path: Path,
) -> None:
    from scripts.serve_public_dashboards import _verified_recent_shioaji_status

    snapshot = tmp_path / "artifacts/live/data_monitor/shioaji_status.json"
    payload = {
        "dashboard_schema_version": 5,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "health": "waiting",
        "read_only": True,
        "simulation_only": True,
        "production_order_possible": False,
        "pipelines": [],
    }
    snapshot_service._atomic_json(snapshot, payload, compact=True)
    assert _verified_recent_shioaji_status(tmp_path) is not None
    snapshot_service._atomic_json(
        snapshot, {**payload, "production_order_possible": True}, compact=True,
    )
    assert _verified_recent_shioaji_status(tmp_path) is None
    snapshot.write_text(json.dumps(payload)[:-1] + ',"bad":NaN}', encoding="utf-8")
    assert _verified_recent_shioaji_status(tmp_path) is None
    snapshot_service._atomic_json(snapshot, payload, compact=True)
    snapshot.chmod(0o666)
    assert _verified_recent_shioaji_status(tmp_path) is None
    snapshot.chmod(0o600)
    original = snapshot.with_name("original.json")
    snapshot.rename(original)
    snapshot.symlink_to(original)
    assert _verified_recent_shioaji_status(tmp_path) is None


@pytest.mark.parametrize(
    ("path", "needle"),
    [
        ("/time-axis.js", b"buildTimeAxis"),
        ("/dashboard-core.js", b"StockAgentDashboard"),
        ("/dashboard-acquisition.js", b"StockAgentAcquisition"),
        ("/tw-day-trade/presentation.js", b"StockAgentTwPresentation"),
        ("/tw-day-trade/detail-components.js", b"StockAgentTwDetailComponents"),
        ("/tw-day-trade/chart-renderer.js", b"StockAgentTwChart"),
        ("/vendor/uplot/uPlot.iife.min.js", b"uPlot"),
        ("/tw-overnight/presentation.js", b"StockAgentTwPresentation"),
        ("/tw-overnight/detail-components.js", b"StockAgentTwDetailComponents"),
        ("/tw-overnight/chart-renderer.js", b"StockAgentTwChart"),
    ],
)
def test_public_gateway_serves_shared_javascript(path: str, needle: bytes) -> None:
    server = _test_server()
    try:
        handler = SimpleNamespace(server=server)
        response = PublicDashboardHandler._static_response(handler, path)
        assert response is not None
        assert response.content_type == "text/javascript; charset=utf-8"
        assert response.cache_control == "public, max-age=31536000, immutable"
        assert needle in response.body
    finally:
        server.server_close()


def test_public_gateway_serves_finlab_page_and_assets() -> None:
    server = _test_server()
    try:
        handler = SimpleNamespace(server=server)
        for path, content_type, needle in (
            ("/finlab/", "text/html; charset=utf-8", b"FinLab API"),
            ("/finlab/app.js", "text/javascript; charset=utf-8", b"quota-used"),
            ("/finlab/styles.css", "text/css; charset=utf-8", b"finlab-table-scroll"),
        ):
            response = PublicDashboardHandler._static_response(handler, path)
            assert response is not None
            assert response.content_type == content_type
            assert needle in response.body
            if path in {"/finlab/", "/finlab/app.js"}:
                assert response.cache_control == "no-cache, must-revalidate"
        page = PublicDashboardHandler._static_response(handler, "/finlab/").body
        assert re.search(rb'src="app\.js\?v=\d+"', page)
        assert b'id="volume-progress"' in page
        assert b'id="volume-total"' in page
        assert b'id="history-overview"' in page
        assert b'id="dataset-group"' in page
        assert b'id="dataset-sort"' in page
    finally:
        server.server_close()


def test_public_gateway_serves_finmind_page_and_assets() -> None:
    server = _test_server()
    try:
        handler = SimpleNamespace(server=server)
        for path, content_type, needle in (
            ("/finmind/", "text/html; charset=utf-8", b"FinMind API"),
            ("/finmind/app.js", "text/javascript; charset=utf-8", b"quota-used"),
            ("/finmind/styles.css", "text/css; charset=utf-8", b"finlab-table-scroll"),
        ):
            response = PublicDashboardHandler._static_response(handler, path)
            assert response is not None
            assert response.content_type == content_type
            assert needle in response.body
            if path in {"/finmind/", "/finmind/app.js"}:
                assert response.cache_control == "no-cache, must-revalidate"
    finally:
        server.server_close()


def test_finmind_cache_reads_new_estimate_generation_before_ttl(tmp_path, monkeypatch):
    from scripts import serve_public_dashboards as module
    from downloader.artifact_io import atomic_write_json

    snapshot = tmp_path / 'data_finmind/eta_status.json'
    snapshot.parent.mkdir()
    calls = []
    def status(root):
        calls.append(root)
        return {'generated_at_utc': 'safe', 'revision': json.loads(snapshot.read_text())['revision']}
    monkeypatch.setattr(module, 'build_finmind_public_status', status)
    server = _test_server()
    server.repo_root = tmp_path
    handler = SimpleNamespace(server=server)
    try:
        atomic_write_json(snapshot, {'revision': 1})
        first = PublicDashboardHandler._api_response(handler, '/finmind/api/status', '')
        again = PublicDashboardHandler._api_response(handler, '/finmind/api/status', '')
        assert first is again and len(calls) == 1
        atomic_write_json(snapshot, {'revision': 2})
        latest = PublicDashboardHandler._api_response(handler, '/finmind/api/status', '')
        assert json.loads(latest.body)['revision'] == 2
        assert len(calls) == 2
        assert latest.cache_control == 'no-store'
    finally:
        server.server_close()


def test_finmind_browser_renders_and_filters_without_provider_calls(protocol_server) -> None:
    playwright = pytest.importorskip("playwright.sync_api")
    from playwright.sync_api import Error as PlaywrightError
    from scripts.probe_browser_runtime import browser_profile_launch_options

    now = "2026-09-25T08:00:00+00:00"
    # This independent rolling quota chart must stay within its 1-day window
    # and 12-minute continuity bound; dataset/session date identities stay fixed.
    quota_now = datetime.now(UTC)
    datasets = [
        {"id": key, "label": label, "kind": kind, "state": state,
         "target_partitions": target, "complete_partitions": complete,
         "pending_partitions": target - complete, "deferred_partitions": 0,
         "rows": rows, "local_bytes": size, "first_data_date": "2005-01-03",
         "last_data_date": "2026-09-24", "last_receipt_at_utc": now,
         "minimum_network_seconds_remaining": 1200 if kind == "session_history" else None}
        for key, label, kind, state, target, complete, rows, size in [
            ("TaiwanStockStatisticsOfOrderBookAndTrade", "全市場委託與成交統計", "session_history", "backfilling", 100, 5, 1000, 6000),
            ("TaiwanVariousIndicators5Seconds", "全市場盤中指標", "session_history", "backfilling", 100, 4, 900, 5000),
            ("TaiwanStockTradingDate", "台股交易日曆", "reference", "complete", 1, 1, 100, 400),
            ("TaiwanStockInfoWithWarrant", "權證主檔全表快照", "snapshot", "complete", 1, 1, 2000, 8000),
        ]
    ]
    payload = {
        "schema_version": 1, "generated_at_utc": now, "read_only": True,
        "production_control_possible": False, "health": "updating", "status_age_seconds": 12,
            "acquisition": {"state": "backfilling", "observed_at_utc": now,
                            "total_session_day_tasks": 200, "complete_session_day_tasks": 9,
                            "total_tasks": 202, "complete_tasks": 11, "pending_tasks": 191,
                            "observed_empty_tasks": 0, "not_entitled_tasks": 0,
                            "unknown_universe_datasets": 0,
                        "pending_session_day_tasks": 191, "retry_deferred_tasks": 0,
                        "minimum_network_seconds_remaining": 2292,
                        "last_task": {"dataset": datasets[0]["id"], "date": "2026-09-24", "status": "complete", "rows": 271},
                        "active_task": {"dataset": datasets[1]["id"], "date": "2026-09-23", "started_at_utc": now},
                        "queue_preview": [{"dataset": datasets[1]["id"], "date": "2026-09-22"}],
                        "news": "disabled_by_user"},
        "quota": {"state": "complete_worker_window", "official_requests_per_hour": 300,
                  "observed_requests_60m": 12, "worker_headroom_60m": 288,
                  "tracking_started_at_utc": "2026-09-25T06:00:00+00:00",
                  "history": [{"at_utc": (quota_now - timedelta(minutes=2)).isoformat(),
                               "observed_requests_60m": 2},
                              {"at_utc": (quota_now - timedelta(minutes=1)).isoformat(),
                               "observed_requests_60m": 12}]},
        "storage": {"local_bytes": 19400, "filesystem_free_bytes": 1000000000,
                    "estimated_total_bytes": None},
        "datasets": datasets,
        "scope": {"cold_published": False},
    }
    try:
        with playwright.sync_playwright() as p:
            # Explicit 2D runtime workaround for this SVG page: WSL's default
            # software-GL path can stall native rAF. This is not WebGL coverage.
            browser = p.chromium.launch(**browser_profile_launch_options("cpu-2d"))
            try:
                for width in (1280, 390):
                    page = browser.new_page(viewport={"width": width, "height": 800})
                    page.route("**/finmind/api/status", lambda route: route.fulfill(
                        status=200, content_type="application/json", body=json.dumps(payload)))
                    page.goto(f"http://127.0.0.1:{protocol_server.port}/finmind/", wait_until="domcontentloaded")
                    page.locator("#finmind-health").get_by_text("歷史回補進行中").wait_for(timeout=5000)
                    assert page.locator("#pipeline-grid .pipeline-card:not(.skeleton)").count() == 0
                    assert "11 / 202" in page.locator("#download-progress-label").text_content()
                    page.evaluate("() => {StockAgentAcquisition.reveal('backfill');document.getElementById('backfill').scrollIntoView({block:'start',behavior:'instant'});}")
                    page.wait_for_function("() => document.querySelectorAll('#dataset-rows tr').length === 4")
                    page.evaluate("() => {StockAgentAcquisition.reveal('traffic');document.getElementById('quota-chart').scrollIntoView({block:'start',behavior:'instant'});}")
                    quota_series = page.locator("#quota-chart polyline.series")
                    quota_series.wait_for()
                    assert quota_series.count() == 1
                    assert quota_series.get_attribute("points") == "58.00,218.69 926.00,212.16"
                    assert page.locator("#quota-chart-empty").is_hidden()
                    page.evaluate("() => {StockAgentAcquisition.reveal('pipelines');document.getElementById('pipelines').scrollIntoView({block:'start',behavior:'instant'});}")
                    page.wait_for_function("() => document.querySelectorAll('#pipeline-grid .pipeline-card:not(.skeleton)').length === 4")
                    page.get_by_role("button", name="盤中歷史").click()
                    assert page.locator("#pipeline-grid .pipeline-card").count() == 2
                    page.get_by_role("button", name="主檔／日曆").click()
                    assert page.locator("#pipeline-grid .pipeline-card").count() == 2
                    page.get_by_role("button", name="全部", exact=True).click()
                    assert page.locator("#pipeline-grid .pipeline-card").count() == 4
                    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
                    page.close()
            finally:
                browser.close()
    except PlaywrightError as exc:
        if "Executable doesn't exist" in str(exc):
            pytest.skip("Playwright Chromium is not installed")
        raise


def test_finlab_browser_recovers_from_temporary_status_failure(protocol_server) -> None:
    playwright = pytest.importorskip("playwright.sync_api")
    from playwright.sync_api import Error as PlaywrightError
    from scripts.probe_browser_runtime import browser_profile_launch_options

    payload = {
        "health": "active", "monitor_age_seconds": 4, "quota_age_seconds": 6,
        "quota": {}, "quota_history": [], "acquisition": {}, "release_gate": {},
        "training": {}, "storage": {}, "datasets": [],
        "workload": {
            "state": "available", "generated_at_utc": "2026-09-28T02:00:00Z",
            "transfer": {"completed_bytes": 60 * 1024 ** 2,
                         "remaining_bytes_estimate": 60 * 1024 ** 2,
                         "total_bytes_estimate": 120 * 1024 ** 2, "ratio": .5},
            "unknown_transfer_keys": 0, "unknown_record_keys": 0,
            "work_time": {"completed_seconds": 300, "remaining_seconds_estimate": 100,
                          "total_seconds_estimate": 400, "unknown_keys": 0, "ratio": .75},
            "records": [{"unit": "wide_values", "label": "寬表非空資料格",
                         "local_count": 10000, "completed_count": 5000,
                         "remaining_estimate": 5000, "total_estimate": 10000, "ratio": .5}],
            "scenarios": {"reference": {"finish_at_utc": "2026-09-29T00:07:00Z",
                                         "processing_seconds": 420, "quota_opening_wait_seconds": 78000}},
        },
    }
    attempts = 0

    def status_route(route):
        nonlocal attempts
        attempts += 1
        if attempts in {1, 3}:
            route.fulfill(status=503, content_type="application/json", body='{"error":"temporarily_unavailable"}')
        elif attempts == 5:
            route.fulfill(status=200, content_type="application/json", body=json.dumps({**payload, "datasets": [None]}))
        else:
            route.fulfill(status=200, content_type="application/json", body=json.dumps(payload))

    try:
        with playwright.sync_playwright() as p:
            browser = p.chromium.launch(**browser_profile_launch_options("cpu-2d"))
            try:
                page = browser.new_page()
                page.route("**/finlab/api/status", status_route)
                page.goto(f"http://127.0.0.1:{protocol_server.port}/finlab/", wait_until="domcontentloaded")
                page.locator("#finlab-health").get_by_text("面板暫時無法讀取").wait_for(timeout=5000)
                page.locator("#finlab-health").get_by_text("資料觀測正常").wait_for(timeout=8000)
                assert attempts >= 2
                assert "前前" not in page.locator("#finlab-freshness").inner_text()
                assert page.locator("#pipeline-grid .pipeline-card:not(.skeleton)").count() == 0
                page.evaluate("() => {StockAgentAcquisition.reveal('pipelines');document.getElementById('pipelines').scrollIntoView({block:'start',behavior:'instant'});}")
                # Current FinLab distinguishes private cold release from remote
                # READY: six existing pipeline cards, not the old five-card UI.
                page.wait_for_function("() => document.querySelectorAll('#pipeline-grid .pipeline-card:not(.skeleton)').length === 6")
                assert page.locator("#volume-downloaded").text_content() == "60 MiB"
                assert page.locator("#volume-total").text_content() == "約 120 MiB"
                page.evaluate("window.StockAgentAcquisition.reveal('workload')")
                assert page.locator("#volume-downloaded").is_visible()
                # Read-only assertions must not depend on Chromium animation frames:
                # headless WSL may suppress rAF, making scroll_into_view hang.
                assert page.locator("#volume-progress-label").is_visible()
                # General tables have their own denominator; minute history
                # is a separate workload, not silently included in this bar.
                assert page.locator("#volume-progress-label").text_content() == "50.0% · 一般表可估範圍（分鐘另列）"
                assert page.locator("#volume-progress").get_attribute("value") == "0.5"
                assert page.locator("#workload-time-progress").get_attribute("value") == "0.75"
                assert "75.0%" in page.locator("#workload-time-ratio").text_content()
                assert "2026" in page.locator("#download-global-eta").text_content()
                assert "10,000" in page.locator("#workload-records").text_content()
                assert "5,000" in page.locator("#workload-records").text_content()
                assert page.locator("#download-progress").count() == 0
                page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
                page.locator("#finlab-health").get_by_text("更新暫停，顯示上次資料").wait_for(timeout=5000)
                assert page.locator("#pipeline-grid .pipeline-card").count() == 6
                page.locator("#finlab-health").get_by_text("資料觀測正常").wait_for(timeout=8000)
                assert attempts >= 4
                page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
                page.locator("#finlab-health").get_by_text("資料顯示失敗").wait_for(timeout=5000)
                assert attempts == 5
            finally:
                browser.close()
    except PlaywrightError as error:
        if "Executable doesn't exist" in str(error):
            pytest.skip("Playwright Chromium is not installed")
        raise


def test_finlab_page_reuses_shioaji_information_architecture() -> None:
    from pathlib import Path

    root = Path(__file__).resolve().parents[1] / "services"
    finlab = (root / "finlab_dashboard/index.html").read_text(encoding="utf-8")
    shioaji = (root / "shioaji_api_dashboard/index.html").read_text(encoding="utf-8")
    for section in ("pipelines", "traffic", "storage", "backfill", "capture", "method"):
        assert f'id="{section}"' in finlab
        assert f'id="{section}"' in shioaji
    for component in ("pipeline-grid", "pipeline-toolbar", "kpi-grid", "storage-layout", "capture-card"):
        assert component in finlab and component in shioaji
    assert 'href="../shioaji/styles.css' in finlab
    assert "單鍵估計耗時" in finlab


def test_public_gateway_serves_traffic_performance_stylesheet() -> None:
    server = _test_server()
    try:
        handler = SimpleNamespace(server=server)
        response = PublicDashboardHandler._static_response(
            handler, "/traffic/performance.css"
        )
        assert response is not None
        assert response.content_type == "text/css; charset=utf-8"
        assert response.cache_control == "public, max-age=31536000, immutable"
        assert b"browser-performance-table" in response.body
    finally:
        server.server_close()


def test_public_gateway_serves_local_uplot_stylesheet() -> None:
    server = _test_server()
    try:
        handler = SimpleNamespace(server=server)
        response = PublicDashboardHandler._static_response(
            handler, "/vendor/uplot/uPlot.min.css"
        )
        assert response is not None
        assert response.content_type == "text/css; charset=utf-8"
        assert response.cache_control == "public, max-age=31536000, immutable"
        assert b".uplot" in response.body
    finally:
        server.server_close()


def test_public_gateway_serves_shared_responsive_stylesheet() -> None:
    server = _test_server()
    try:
        handler = SimpleNamespace(server=server)
        response = PublicDashboardHandler._static_response(
            handler, "/dashboard-responsive.css"
        )
        assert response is not None
        assert response.content_type == "text/css; charset=utf-8"
        assert response.cache_control == "public, max-age=31536000, immutable"
        assert b"dashboard-responsive-table" in response.body
        assert b"dashboard-nav-toggle" in response.body
    finally:
        server.server_close()


def test_data_monitor_summary_omits_heavy_detail_rows(tmp_path: Path) -> None:
    server = _test_server()
    server.repo_root = tmp_path
    try:
        full = server.cached_local_json(
            cache_key="data-monitor-test-full",
            ttl_seconds=60.0,
            cache_control="no-store",
            builder=lambda: {
                "schema_version": 1,
                "generated_at_utc": "2026-08-17T00:00:00+00:00",
                "health": "active",
                "read_only": True,
                "production_control_possible": False,
                "summary": {"registered_items": 390},
                "endpoint_inventory": {"total": 390},
                "provider_summaries": [{"provider": "fixture"}],
                "market_categories": [{"id": "crypto", "items": 5}],
                "record_inventory_progress": {"selected_files": 7, "inspected_files": 6},
                "definitions": {"freshness": "fixture"},
                "tw_public_acquisition": {"observation": {"registered": 159}},
                "finlab_acquisition": {"downloaded": 7, "catalog_total": 20},
                "groups": [{"id": "large"}],
                "sources": [{"endpoint_id": "private-heavy-row"}],
            },
        )
        server.data_monitor_status = lambda **_kwargs: full  # type: ignore[method-assign]
        summary = json.loads(server.data_monitor_summary().body)
        assert summary["summary"]["registered_items"] == 390
        assert summary["groups"] == [{"id": "large"}]
        assert summary["tw_public_acquisition"]["observation"]["registered"] == 159
        assert summary["finlab_acquisition"] == {"downloaded": 7, "catalog_total": 20}
        assert summary["market_categories"] == [{"id": "crypto", "items": 5}]
        assert summary["record_inventory_progress"]["selected_files"] == 7
        assert "sources" not in summary
        assert "private-heavy-row" not in json.dumps(summary)
        details = json.loads(server.data_monitor_details().body)
        assert details["sources"] == [{"endpoint_id": "private-heavy-row"}]
        assert "summary" not in details
        assert "groups" not in details
    finally:
        server.server_close()


def test_data_monitor_provider_page_and_filtered_api(tmp_path: Path) -> None:
    server = _test_server()
    server.repo_root = tmp_path
    try:
        handler = SimpleNamespace(server=server)
        page = PublicDashboardHandler._static_response(
            handler, "/data-monitor/providers/MOPS%20%2F%20%E5%85%AC%E9%96%8B/"
        )
        assert page is not None and b'provider.js' in page.body
        assert PublicDashboardHandler._static_response(
            handler, "/data-monitor/providers/../"
        ) is None
        script = PublicDashboardHandler._static_response(handler, "/data-monitor/provider.js")
        assert script is not None and b"provider-name" in script.body
        payload = server.cached_local_json(
            cache_key="provider-fixture", ttl_seconds=60, cache_control="no-store",
            builder=lambda: {
                "read_only": True, "production_control_possible": False,
                "sources": [
                    {"id": "a", "provider": "FinMind", "operation_state": "complete",
                     "in_active_scope": True},
                    {"id": "b", "provider": "TWSE", "operation_state": "unable",
                     "in_active_scope": True},
                ],
            },
        )
        server.data_monitor_status = lambda **_kwargs: payload  # type: ignore[method-assign]
        selected = json.loads(server.data_monitor_provider("FinMind").body)
        assert selected["provider"] == "FinMind"
        assert [row["id"] for row in selected["sources"]] == ["a"]
        assert selected["read_only"] is True
        assert PublicDashboardHandler._provider_query("name=FinMind") == {
            "provider": "FinMind", "offset": 0, "limit": 30,
            "search": "", "operation": "all", "market": "all",
        }
        with pytest.raises(InvalidPublicRequest):
            PublicDashboardHandler._provider_query("name=FinMind&name=TWSE")
        with pytest.raises(PublicRouteNotFound):
            server.data_monitor_provider("Missing")
    finally:
        server.server_close()


def test_tick_catalog_route_projects_snapshot_without_database_or_api(monkeypatch, tmp_path):
    from stockagent.live import tick_inventory

    server = _test_server()
    server.repo_root = tmp_path
    try:
        row = tick_inventory._row("sample", "期貨", "FinMind", "taiwan_derivatives",
                                  count=12, days=2, first="2026-10-21", last="2026-10-22")
        payload = server.cached_local_json(cache_key="tick-fixture", ttl_seconds=60,
            cache_control="no-store", builder=lambda: {"tick_inventory": {
                "version": 1, "revision": "sample-revision", "groups": [row], "datasets": [row],
                "providers": ["FinMind"], "observed_at_utc": "2026-10-25T03:00:00Z"}})
        server.data_monitor_status = lambda: payload
        def forbidden(*args, **kwargs):
            raise AssertionError("HTTP inventory reads cannot query source databases")
        monkeypatch.setattr(tick_inventory, "_database", forbidden)
        result = json.loads(server.data_monitor_ticks(provider="FinMind", kind="trade").body)
        assert result["rows"][0]["count"] == 12 and result["rows"][0]["days"] == 2
        assert result["rows"][0]["latest_date"] == "2026-10-22"
        assert "last" not in result["rows"][0]
        assert result["read_only"] and not result["production_control_possible"]
        assert result["revision"] == "sample-revision"
        handler = SimpleNamespace(server=server)
        for asset in ("ticks.js", "ticks.css", "storage.js", "storage.css"):
            assert PublicDashboardHandler._static_response(handler, "/data-monitor/" + asset) is not None
        parsed = PublicDashboardHandler._tick_query("provider=FinMind&market=taiwan_derivatives&kind=trade&detail=1")
        assert parsed == {"provider": "FinMind", "market": "taiwan_derivatives", "kind": "trade",
                          "search": "", "detail": True, "offset": 0, "limit": 30}
        handler._tick_query = PublicDashboardHandler._tick_query
        response = PublicDashboardHandler._api_response(handler, "/data-monitor/api/ticks", "provider=FinMind")
        assert json.loads(response.body)["rows"][0]["id"] == "sample"
    finally:
        server.server_close()


@pytest.mark.parametrize("query", ["limit=101", "offset=-1", "provider=a&provider=b", "kind=ticks",
                                  "market=unknown", "detail=true", "q=%00", "q=" + "x" * 121,
                                  "provider=", "file=/secret", "offset=nan"])
def test_tick_catalog_query_rejects_invalid_or_unbounded_requests(query):
    with pytest.raises(InvalidPublicRequest):
        PublicDashboardHandler._tick_query(query)


@pytest.mark.parametrize("query", ["grain=15m", "grain=daily&grain=1m", "kind=invalid", "limit=101",
                                  "offset=-1", "provider=a&provider=b", "file=/secret", "q=%00", "market=unknown"])
def test_market_series_query_rejects_ambiguous_or_unbounded_requests(query):
    with pytest.raises(InvalidPublicRequest):
        PublicDashboardHandler._series_query(query)


def test_market_series_gateway_uses_snapshot_and_preserves_metadata_dates(tmp_path, monkeypatch):
    from stockagent.live.bar_inventory import _row
    import stockagent.live.bar_inventory as bars
    server = _test_server()
    server.repo_root = tmp_path
    try:
        payload = server.cached_local_json(cache_key="series-fixture", ttl_seconds=60, cache_control="no-store",
            builder=lambda: {"bar_inventory": {"version": 1, "revision": "v1", "groups": [
                _row("daily", "收盤價", "FinLab", "taiwan_equity", "daily", count=5, days=3,
                     earliest_date="2020-01-01", latest_date="2026-10-22") ]}})
        server.data_monitor_status = lambda: payload
        monkeypatch.setattr(bars, "_database", lambda *args: pytest.fail("HTTP cannot query source databases"))
        handler = SimpleNamespace(server=server, _series_query=PublicDashboardHandler._series_query)
        response = PublicDashboardHandler._api_response(handler, "/data-monitor/api/series", "grain=daily&provider=FinLab")
        result = json.loads(response.body)
        assert result["rows"][0]["latest_date"] == "2026-10-22"
        assert result["rows"][0]["count"] == 5 and result["rows"][0]["days"] == 3
        assert "last" not in result["rows"][0] and result["read_only"]
        assert PublicDashboardHandler._series_query("grain=1m&kind=bar")["grain"] == "1m"
    finally:
        server.server_close()


def test_tick_summary_omits_contract_list_and_preserves_days_in_provider_projection():
    from stockagent.live.data_monitor_dashboard import project_data_monitor_summary
    from stockagent.live.data_monitor_providers import project_provider_detail
    snapshot = {"tick_inventory": {"version": 1, "groups": [{"id": "g"}],
                                    "datasets": [{"id": "private-heavy-list"}]},
                "sources": [{"id": "source", "provider": "FinMind", "record_stats": {
                    "count": 9, "days": 2, "first": "2026-10-21", "last": "2026-10-22",
                    "date_basis": "event dates", "private_path": "/secret"}}]}
    result = project_data_monitor_summary(snapshot)
    assert "datasets" not in result["tick_inventory"] and "sources" not in result
    provider = project_provider_detail(snapshot, "FinMind")
    assert provider["sources"][0]["record_stats"]["days"] == 2
    assert "private_path" not in str(provider)


def test_tick_browser_filters_paging_provider_scope_and_mobile_layout(protocol_server):
    from playwright.sync_api import sync_playwright
    from scripts.probe_browser_runtime import browser_profile_launch_options
    from stockagent.live.tick_inventory import _row, tick_page
    from stockagent.live.bar_inventory import series_page
    from urllib.parse import parse_qs, urlsplit

    groups = [_row("finlab:tw_tick", "台股逐筆", "FinLab", "taiwan_equity", count=9, days=2,
                   first="2026-05-14", last="2026-10-22", statistics_state="receipt_index")]
    groups += [_row("finmind:" + name, name, "FinMind", market, count=index + 10, days=3)
               for index, (name, market) in enumerate([
                   ("Stock", "taiwan_equity"), ("Futures", "taiwan_derivatives"),
                   ("Options", "taiwan_derivatives"), ("Spread", "taiwan_derivatives")])]
    groups += [_row("continuous", "連續期貨", "永豐 Shioaji", "taiwan_derivatives", count=99),
               _row("crypto", "尚未啟用逐筆", "Binance", "crypto", statistics_state="not_enabled")]
    datasets = [row for row in groups if row["id"] != "continuous"] + [
        _row(f"contract:{i:02}", f"合約 {i:02}", "永豐 Shioaji", "taiwan_derivatives", count=i + 1)
        for i in range(40)]
    inventory = {"version": 1, "revision": "first", "observed_at_utc": "2026-10-25T03:00:00Z",
                 "groups": groups, "datasets": datasets, "providers": ["FinLab", "FinMind", "永豐 Shioaji", "Binance"],
                 "dataset_count": len(datasets), "group_count": len(groups)}
    observed_requests = []
    def respond(route):
        query = parse_qs(urlsplit(route.request.url).query)
        value = lambda key, default: query.get(key, [default])[0]
        payload = series_page({"version": 1, "revision": "bars", "groups": []}, inventory,
            grain=value("grain", "all"), provider=value("provider", "all"), market=value("market", "all"),
            kind=value("kind", "all"), search=value("q", ""), detail=value("detail", "0") == "1",
            offset=int(value("offset", "0")), limit=int(value("limit", "30")))
        observed_requests.append({"query": query, "revision": payload["revision"], "rows": len(payload["rows"])})
        route.fulfill(content_type="application/json", body=json.dumps(payload))

    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(**browser_profile_launch_options("cpu-2d"))
        try:
            for width in (1280, 390):
                page = browser.new_page(viewport={"width": width, "height": 844})
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.route("**/data-monitor/api/series?*", respond)
                page.route("**/data-monitor/api/summary", lambda route: route.fulfill(content_type="application/json",
                    body=json.dumps({"summary": {}, "groups": [], "sources": [], "provider_summaries": []})))
                page.goto(f"http://127.0.0.1:{protocol_server.port}/data-monitor/#tick-inventory", wait_until="domcontentloaded")
                page.wait_for_function("() => document.querySelectorAll('#tick-rows tr').length === 7")
                assert page.locator("#acq-ticks").get_attribute("open") is not None
                assert "筆數待核實" in page.locator('[data-tick-id="crypto"]').inner_text()
                page.locator("#tick-provider").select_option("FinMind")
                page.wait_for_function("() => document.querySelectorAll('#tick-rows tr').length === 4")
                page.locator("#tick-market").select_option("taiwan_derivatives")
                page.wait_for_function("() => document.querySelectorAll('#tick-rows tr').length === 3")
                page.locator("#tick-kind").select_option("book")
                page.locator("#tick-empty").wait_for(state="visible")
                assert page.locator("#tick-rows tr").count() == 0
                page.locator("#tick-kind").select_option("all")
                page.locator("#tick-search").fill("Options")
                page.wait_for_function("() => document.querySelectorAll('#tick-rows tr').length === 1")
                assert "Options" in page.locator("#tick-rows").inner_text()
                page.locator("#tick-search").fill("")
                page.locator("#tick-provider").select_option("永豐 Shioaji")
                page.locator("#tick-detail").select_option("1")
                page.wait_for_function("() => document.querySelectorAll('#tick-rows tr').length === 30")
                # A changed producer generation must reset the page, not mix
                # contracts from two different snapshots during append.
                inventory["revision"] = f"changed-{width}"
                inventory["datasets"][-1]["count"] += 1
                page.locator("#tick-more").click()
                try:
                    page.wait_for_function("() => document.querySelectorAll('#tick-rows tr').length === 30 && !document.querySelector('#tick-more').disabled", timeout=8000)
                except Exception:
                    print(json.dumps({"width": width, "requests": observed_requests[-8:], "dom": page.evaluate("() => ({rows:document.querySelectorAll('#tick-rows tr').length, error:document.querySelector('#tick-error').textContent, disabled:document.querySelector('#tick-more').disabled, count:document.querySelector('#tick-result-count').textContent})")}, ensure_ascii=False))
                    raise
                page.locator("#tick-more").click()
                page.wait_for_function("() => document.querySelectorAll('#tick-rows tr').length === 40")
                assert page.locator("#tick-more").is_hidden()
                assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
                assert not errors
                page.close()
        finally:
            browser.close()


def test_provider_browser_deep_link_search_and_mobile_layout(protocol_server) -> None:
    playwright = pytest.importorskip("playwright.sync_api")
    from playwright.sync_api import Error as PlaywrightError
    from scripts.probe_browser_runtime import browser_profile_launch_options

    rows = [
        {"id": "finlab:price:收盤價", "endpoint_id": "finlab:price:收盤價", "title": "收盤價",
         "provider": "FinLab", "market_category": "taiwan_public",
         "market_category_label": "臺灣公開資料", "operation_state": "reference",
         "registry_alias": True, "record_stats": {"state": "verified", "count": 100,
         "first": "2014-01-02", "last": "2026-09-25"},
         "acquisition_progress": {"state": "reference", "label": "請見目錄收據"}},
        {"id": "finlab:price:開盤價", "endpoint_id": "finlab:price:開盤價", "title": "開盤價",
         "provider": "FinLab", "market_category": "taiwan_public",
         "market_category_label": "臺灣公開資料", "operation_state": "reference",
         "registry_alias": True, "record_stats": {"state": "unverified", "count": None}},
    ]

    def provider_route(route):
        from urllib.parse import parse_qs, urlparse
        query = parse_qs(urlparse(route.request.url).query)
        searched = [row for row in rows if query.get("q", [""])[0] in row["title"]]
        offset = int(query.get("offset", ["0"])[0])
        limit = int(query.get("limit", ["30"])[0])
        result = {
            "read_only": True, "production_control_possible": False,
            "generated_at_utc": "2026-09-26T01:00:00Z", "provider": "FinLab",
            "summary": {"registered": 2, "active_endpoints": 0, "registry_aliases": 2,
                        "operation_state_counts": {"reference": 2},
                        "active_operation_state_counts": {},
                        "inventory_state_counts": {"verified": 1, "unverified": 1},
                        "market_categories": {"臺灣公開資料": 2},
                        "market_category_options": {"taiwan_public": "臺灣公開資料"},
                        "active_current_ratio": None},
            "finlab_acquisition": {"downloaded": 1, "catalog_total": 2, "not_downloaded": 1},
            "page": {"offset": offset, "limit": limit, "matched_total": len(searched),
                     "has_more": offset + limit < len(searched)},
            "sources": searched[offset:offset + limit],
        }
        route.fulfill(status=200, content_type="application/json", body=json.dumps(result))

    try:
        with playwright.sync_playwright() as p:
            # This checks HTML/2D disclosure/search behavior, not GPU/WebGL.
            # Keep the default compositor control probe as a separate failure;
            # an explicit software profile still requires native actionable clicks.
            browser = p.chromium.launch(**browser_profile_launch_options("cpu-2d"))
            try:
                for width in (1280, 390):
                    page = browser.new_page(viewport={"width": width, "height": 800})
                    page.route("**/data-monitor/api/provider?*", provider_route)
                    page.route("**/finlab/api/status", lambda route: route.fulfill(
                        status=200, content_type="application/json",
                        body=json.dumps({"quota": {"used_mb": 10, "limit_mb": 5000,
                                                   "observed_at_utc": "2026-09-26T01:00:00Z"}})))
                    page.goto(f"http://127.0.0.1:{protocol_server.port}/data-monitor/providers/FinLab/",
                              wait_until="domcontentloaded")
                    page.locator("#provider-name").get_by_text("FinLab").wait_for(timeout=8000)
                    assert page.locator("#provider-ratio").text_content() == "不適用"
                    assert page.locator("#provider-source-rows tr").count() == 0
                    page.locator("#acq-catalog > summary").click()
                    page.locator("#provider-sources").scroll_into_view_if_needed()
                    page.wait_for_function("() => document.querySelectorAll('#provider-source-rows tr').length === 2")
                    page.locator("#provider-source-search").fill("收盤")
                    page.get_by_text("1/1 項符合結果").wait_for(timeout=8000)
                    assert page.locator("#provider-source-rows tr").count() == 1
                    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
                    if width == 390:
                        assert page.locator("#provider-source-rows td").first.evaluate(
                            "element => getComputedStyle(element).display"
                        ) == "flex"
                    page.close()
            finally:
                browser.close()
    except PlaywrightError as exc:
        if "Executable doesn't exist" in str(exc):
            pytest.skip("Playwright Chromium is not installed")
        raise


@pytest.mark.parametrize("browser_test_name", [
    "test_finmind_browser_renders_and_filters_without_provider_calls",
    "test_finlab_browser_recovers_from_temporary_status_failure",
    "test_provider_browser_deep_link_search_and_mobile_layout",
])
def test_browser_interaction_errors_are_not_environment_skips(
    browser_test_name, monkeypatch,
) -> None:
    from contextlib import contextmanager
    from types import SimpleNamespace

    playwright = pytest.importorskip("playwright.sync_api")

    def broken_navigation(*_args, **_kwargs):
        raise playwright.Error("synthetic page navigation failure after browser launch")

    page = SimpleNamespace(route=lambda *_args: None, goto=broken_navigation)
    browser = SimpleNamespace(new_page=lambda **_kwargs: page, close=lambda: None)

    @contextmanager
    def fake_playwright():
        yield SimpleNamespace(chromium=SimpleNamespace(launch=lambda **_kwargs: browser))

    monkeypatch.setattr(playwright, "sync_playwright", fake_playwright)
    with pytest.raises(playwright.Error, match="synthetic page navigation failure"):
        globals()[browser_test_name](SimpleNamespace(port=1))


def test_data_monitor_summary_uses_exact_producer_projection_and_rejects_stale_source(
    tmp_path: Path,
) -> None:
    from scripts import serve_public_dashboards as public_module

    source = tmp_path / "artifacts/live/data_monitor/public_status.json"
    original = {
        "schema_version": 8,
        "generated_at_utc": "2026-09-25T00:00:00+00:00",
        "health": "critical",
        "read_only": True,
        "production_control_possible": False,
        "summary": {"registered_items": 3},
        "sources": [{"id": "private-heavy-row"}],
    }
    snapshot_service._atomic_json(source, original, compact=True)
    snapshot_service._write_public_summary_snapshot(source, original)
    sidecar = source.with_name("public_summary.json")
    server = _test_server()
    server.repo_root = tmp_path
    server.data_monitor_status = lambda **_kwargs: (_ for _ in ()).throw(  # type: ignore[method-assign]
        AssertionError("matching projection must not parse the full status")
    )
    try:
        summary = json.loads(server.data_monitor_summary().body)
        assert summary["health"] == "critical"
        assert summary["summary"] == {"registered_items": 3}
        assert "sources" not in summary
        sidecar.chmod(0o666)
        assert public_module._verified_data_monitor_summary(tmp_path) is None
        sidecar.chmod(0o600)
        assert public_module._verified_data_monitor_summary(tmp_path) == summary
        original_sidecar = sidecar.with_name("public_summary.original.json")
        sidecar.rename(original_sidecar)
        sidecar.symlink_to(original_sidecar)
        assert public_module._verified_data_monitor_summary(tmp_path) is None
        replacement = {**original, "health": "degraded"}
        snapshot_service._atomic_json(source, replacement, compact=True)
        assert public_module._verified_data_monitor_summary(tmp_path) is None
    finally:
        server.server_close()


def test_data_monitor_summary_projection_falls_back_when_source_changes(
    tmp_path: Path,
) -> None:
    source = tmp_path / "artifacts/live/data_monitor/public_status.json"
    original = {
        "schema_version": 8, "health": "critical", "read_only": True,
        "production_control_possible": False, "summary": {"registered_items": 3},
    }
    snapshot_service._atomic_json(source, original, compact=True)
    snapshot_service._write_public_summary_snapshot(source, original)
    snapshot_service._atomic_json(
        source, {**original, "health": "degraded"}, compact=True,
    )
    server = _test_server()
    server.repo_root = tmp_path
    try:
        summary = json.loads(server.data_monitor_summary().body)
        assert summary["health"] == "degraded"
    finally:
        server.server_close()


def test_data_monitor_storage_operations_are_sanitized_background_receipts(tmp_path, monkeypatch):
    from stockagent.data_sync import storage_progress as operations
    server = _test_server()
    server.repo_root = tmp_path
    try:
        def unexpected_work(*args, **kwargs):
            raise AssertionError("HTTP must never collect receipts or run a scheduler")
        monkeypatch.setattr(operations, "collect", unexpected_work)
        from stockagent.service_layout import service_path
        snapshot = service_path("data_monitor/storage_status.json", root=tmp_path)
        snapshot.parent.mkdir(parents=True)
        stamp = time.time()
        row = operations.task("retirement", "enrolled", state="running", phase="decode-originals",
            observed=stamp, done_bytes=100, total_bytes=1000)
        row.update(error="/private/source secret", source="/private/data", label="private account")
        snapshot.write_text(json.dumps({"contract": "stockagent.storage_monitor.v1",
            "operations": {"contract": operations.CONTRACT, "observed_at_utc": operations.iso(stamp), "tasks": [row]}}))
        payload = json.loads(server.data_monitor_storage().body)
        assert len(payload["nodes"]) == 4
        assert payload["operations"]["tasks"][0]["progress"]["completed_bytes"] == 100
        assert "/private" not in json.dumps(payload) and "secret" not in json.dumps(payload)
        assert payload["operations"]["read_only"] is True
    finally:
        server.server_close()


def test_storage_preview_keeps_details_lazy_and_refetches_only_new_observation(protocol_server):
    from playwright.sync_api import sync_playwright, expect
    from scripts.probe_browser_runtime import browser_profile_launch_options
    from stockagent.data_sync import storage_monitor
    from datetime import timedelta

    now = datetime.now(UTC)
    full = storage_monitor.public_status({})
    full['generated_at_utc'] = now.isoformat()
    full["operations"]["observed_at_utc"] = now.isoformat()
    preview = dict(version=1, nodes=full["nodes"], generated_at_utc=now.isoformat(),
                   operations={"state": "available", "observed_at_utc": now.isoformat(), "schedules": []})
    work = dict(version=1, observed=now.isoformat(), jobs=[
        dict(id="frame", current=4, total=8, state="running", unit="batches", observed=now.isoformat())])
    data = dict(summary=dict(storage_preview=preview, current_work=work), groups=[], provider_summaries=[],
                generated_at_utc=now.isoformat())
    calls = []

    def details(route):
        calls.append(full["generated_at_utc"])
        route.fulfill(content_type='application/json', body=json.dumps(full))

    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(**browser_profile_launch_options('cpu-2d'))
        try:
            page = browser.new_page(viewport={"width": 1366, "height": 768})
            page.clock.install(time=now)
            errors = []
            page.on("pageerror", lambda e: errors.append(str(e)))
            page.route('**/data-monitor/api/**', lambda r: r.fulfill(content_type='application/json', body=json.dumps(data)))
            page.route('**/data-monitor/api/storage', details)
            page.goto(f'http://127.0.0.1:{protocol_server.port}/data-monitor/', wait_until='domcontentloaded')
            expect(page.locator('[data-drive]')).to_have_count(8)
            expect(page.locator('[data-job] progress')).to_have_attribute("value", "4")
            assert not calls
            toggle = page.locator('#acq-storage > summary')
            with page.expect_response(lambda r: r.url.endswith('/api/storage')):
                toggle.click()
            expect(page.locator('#storage-capacities .storage-node')).to_have_count(4)
            toggle.click()
            toggle.click()
            page.clock.fast_forward(11000)
            page.wait_for_timeout(120)
            assert len(calls) == 1
            toggle.click()
            new = (now + timedelta(seconds=11)).isoformat()
            data['generated_at_utc'] = preview['generated_at_utc'] = full['generated_at_utc'] = new
            work['observed'] = work['jobs'][0]['observed'] = new
            work['jobs'][0]['current'] = 5
            page.clock.fast_forward(11000)
            expect(page.locator('[data-job] progress')).to_have_attribute("value", "5")
            assert len(calls) == 1
            with page.expect_response(lambda r: r.url.endswith('/api/storage')):
                toggle.click()
            assert calls == [now.isoformat(), new]
            page.clock.fast_forward(60000)
            page.wait_for_timeout(150)
            assert len(calls) == 2
            assert errors == []
        finally:
            browser.close()


def test_storage_poll_catches_one_late_minute_without_reloading_or_busy_polling(protocol_server):
    from playwright.sync_api import sync_playwright
    from scripts.probe_browser_runtime import browser_profile_launch_options
    from stockagent.data_sync import storage_monitor
    payload = storage_monitor.public_status({})
    now = datetime.now(UTC)
    payload['operations']['observed_at_utc'] = now.isoformat()
    calls = []
    def respond(route):
        calls.append(True)
        route.fulfill(content_type='application/json', body=json.dumps(payload))
    with sync_playwright() as pw:
        browser = pw.chromium.launch(**browser_profile_launch_options('cpu-2d'))
        try:
            page = browser.new_page()
            page.clock.install(time=now)
            navigations = []
            page.on('framenavigated',lambda frame:navigations.append(frame.url) if frame==page.main_frame else None)
            page.route('**/data-monitor/api/**', lambda route: route.fulfill(content_type='application/json',
                body=json.dumps({'summary':{},'groups':[],'sources':[],'provider_summaries':[]})))
            page.route('**/data-monitor/api/storage', respond)
            with page.expect_response(lambda r:r.url.endswith('/api/storage')):
                page.goto(f'http://127.0.0.1:{protocol_server.port}/data-monitor/#storage-operations',wait_until='domcontentloaded')
            page.wait_for_timeout(200)
            initial = len(calls)
            with page.expect_response(lambda r:r.url.endswith('/api/storage')):
                page.clock.fast_forward(60000)
            page.wait_for_timeout(150)
            with page.expect_response(lambda r:r.url.endswith('/api/storage')):
                page.clock.fast_forward(12000)
            page.wait_for_timeout(150)
            page.clock.fast_forward(24000)
            page.wait_for_timeout(150)
            assert len(calls) == initial + 2
            assert len(navigations) == 1
        finally:
            browser.close()


def test_storage_long_operation_list_is_lazy_and_remains_accessible(protocol_server):
    from playwright.sync_api import expect, sync_playwright
    from scripts.probe_browser_runtime import browser_profile_launch_options
    from stockagent.data_sync import storage_monitor

    payload = storage_monitor.public_status({})
    now = datetime.now(UTC).isoformat()
    rows = [{'id': f'task-{i}', 'kind': 'retirement', 'label': f'工作 {i}', 'state': 'waiting',
             'phase_label': '等待執行', 'scope': '固定版本', 'observed_at_utc': now,
             'complete_evidence': False, 'progress': {}, 'eta': {'state': 'unknown'}, 'metrics': {}}
            for i in range(250)]
    rows[0].update(kind='packed_archive_total',state='completed',complete_evidence=True,
        label='D → E · 已交接封存累計 · 範例來源',
        metrics={'archive_D_reclaimed_bytes':8192},progress={'completed_bytes':100,'total_bytes':100,
        'completed_items':2,'total_items':2,'metric':'bytes','percent':100})
    # The old and new attempts of the same source share a logical task.
    # The completed attempt must suppress the older unfinished one.
    rows[0]['subject'] = 'same-source'
    rows.append({**rows[0], 'id': 'previous', 'state': 'waiting', 'complete_evidence': False,
                 'observed_at_utc': '2020-01-01T00:00:00Z'})
    payload['operations'] = {'contract': 'stockagent.storage_operations.v1', 'read_only': True,
        'state': 'available', 'observed_at_utc': now, 'summary': {}, 'tasks': rows,
        'overall_eta': {'state': 'unknown'}, 'flow': [], 'schedules': []}
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(**browser_profile_launch_options('cpu-2d'))
        try:
            page = browser.new_page(viewport={'width': 1200, 'height': 900})
            errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.route('**/data-monitor/api/**', lambda route: route.fulfill(content_type='application/json',
                body=json.dumps({'summary': {}, 'groups': [], 'sources': [], 'provider_summaries': []})))
            page.route('**/data-monitor/api/storage', lambda route: route.fulfill(content_type='application/json',
                body=json.dumps(payload)))
            page.goto(f'http://127.0.0.1:{protocol_server.port}/data-monitor/', wait_until='domcontentloaded')
            expect(page.locator('#storage-operation-tasks > article')).to_have_count(6)
            expect(page.locator('[data-storage-progress-badge]')).to_contain_text('8 KiB')
            expect(page.locator('#storage-operation-other-tasks > article')).to_have_count(0)
            page.locator('#acq-storage > summary').click()
            page.locator('#storage-operations-more > summary').click()
            expect(page.locator('#storage-operation-other-tasks > article')).to_have_count(100)
            page.locator('#storage-operation-other-tasks > button').click()
            expect(page.locator('#storage-operation-other-tasks > article')).to_have_count(200)
            page.locator('#storage-operation-other-tasks > button').click()
            expect(page.locator('#storage-operation-other-tasks > article')).to_have_count(243)
            expect(page.locator('[data-operation="task-0"], [data-operation="previous"]')).to_have_count(0)
            first = page.locator('#storage-operation-other-tasks [data-operation-detail]').first
            first.locator('summary').click()
            assert first.evaluate('(node) => node.open')
            first_id = page.locator('#storage-operation-other-tasks > article').first.get_attribute('data-operation')
            rows[int(first_id.rsplit('-',1)[1])]['phase_label'] = '已更新的工作狀態'
            rows[0]['progress'].update(completed_bytes=50,total_bytes=50,completed_items=1,total_items=1)
            page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
            expect(page.locator('#storage-operation-other-tasks > article').first).to_contain_text('已更新的工作狀態')
            expect(page.locator('#storage-operation-other-tasks > article')).to_have_count(243)
            expect(first).to_have_attribute('open', '')
            expect(page.locator('[data-operation="task-0"], [data-operation="previous"]')).to_have_count(0)
            expect(page.locator('[data-storage-progress-badge]')).to_contain_text('8 KiB')
            page.locator('#storage-operations-more > summary').click()
            expect(page.locator('#storage-operation-other-tasks > article')).to_have_count(0)
            assert errors == []
        finally:
            browser.close()


def test_storage_stage_timeline_is_visible_scoped_and_expires_on_desktop_and_mobile(protocol_server):
    from playwright.sync_api import expect, sync_playwright
    from scripts.probe_browser_runtime import browser_profile_launch_options
    from stockagent.data_sync import storage_monitor

    payload = storage_monitor.public_status({})
    flow = [
        {'id': 'd_new', 'label': 'D 已提交', 'state': 'completed'},
        {'id': 'publish', 'label': 'D 來源封存', 'state': 'running',
         'known_current_step_completion_at_utc': '2026-11-05T10:30:00Z'},
        {'id': 'head_handoff', 'label': '來源交接', 'state': 'running', 'unassessed_source_count': 24,
         'known_current_step_completion_at_utc': '2026-11-05T10:32:00Z'},
        {'id': 'nas', 'label': 'NAS 讀回', 'state': 'blocked'},
        {'id': 'daily_merge', 'label': '增量合併', 'state': 'blocked',
         'next_check_at_utc': '2026-11-05T10:31:00Z'},
    ]
    payload['operations'] = {'contract': 'stockagent.storage_operations.v1', 'read_only': True, 'state': 'available',
        'observed_at_utc': datetime.now(UTC).isoformat(), 'summary': {}, 'tasks': [],
        'overall_eta': {'state': 'unknown'}, 'flow': flow, 'schedules': []}
    payload['operations']['tasks'] = [{
        'id':'handoff','kind':'workspace_worker_handoff', 'label':'封存程式交接', 'state':'waiting',
        'phase':'workspace_worker_wait', 'phase_label':'等候交鎖', 'reason':'新版已排隊',
        'progress':{}, 'metrics':{}, 'eta':{}}, {
        'kind':'migration_publication', 'label':'FinMind', 'state':'running', 'subject':'finmind-free',
        'id':'census','phase_label':'清點來源','phase':'censusing_source',
        'progress':{'metric':'items','completed_items':180,'total_items':None},
        'metrics':{'attempt_number':43,'finmind_census_previous_files':800,
                   'finmind_census_excluded_files':500,'finmind_census_estimated_files':300},
        'eta':{'state':'estimated','scope':'finmind_source_census_estimate','remaining_seconds':120,
               'fastest_seconds':60, 'slowest_seconds':240,
               'completion_at_utc':'2026-11-05T11:18:00Z'}}]
    payload['operations']['migration_health'] = {
        'contract':'stockagent.storage_migration_health.v1','observed_at_utc':'2026-11-05T10:32:51Z',
        'checks':[{'id':'worker','state':'waiting','reason':'驗收中'},
                  {'id':'D-headroom','state':'waiting','reason':'等待交鎖'}], 'host_failed_service_count':2,
        'D_target_bytes':32*2**30,'D_available_bytes':40*2**30,'D_next_batch_target_bytes':46*2**30,
        'issues':0, 'waiting':1}
    payload['d_pack_layout']={'observed_at_utc':datetime.now(UTC).isoformat(),'groups':[
        {'label':'舊封裝','present_names':4,'present_name_bytes':100,'missing_names':3,'other_names':1}],
        'incomplete_datasets':2,'stale':False}
    with sync_playwright() as runtime:
        browser = runtime.chromium.launch(**browser_profile_launch_options('cpu-2d'))
        try:
            for width in (1440, 390):
                payload['operations']['state'] = 'available'
                page = browser.new_page(viewport={'width': width, 'height': 900})
                errors = []
                page.on('pageerror', lambda error: errors.append(str(error)))
                page.route('**/data-monitor/api/**', lambda route: route.fulfill(content_type='application/json',
                    body=json.dumps({'summary': {}, 'groups': [], 'sources': [], 'provider_summaries': []})))
                page.route('**/data-monitor/api/storage', lambda route: route.fulfill(content_type='application/json',
                    body=json.dumps(payload)))
                page.goto(f'http://127.0.0.1:{protocol_server.port}/data-monitor/', wait_until='domcontentloaded')
                timeline = page.locator('#storage-phase-timeline')
                expect(timeline.locator('tr')).to_have_count(3)
                expect(timeline).not_to_contain_text('NAS 讀回')
                expect(timeline).not_to_contain_text('D 已提交')
                page.locator('#acq-storage > summary').click()
                timeline.scroll_into_view_if_needed()
                expect(timeline).to_be_visible()
                expect(page.locator('#storage-pack-layout')).to_contain_text('3 個參照名稱當時未定位')
                expect(page.locator('#storage-pack-layout')).to_contain_text('不等於相同數量的原始資料遺失')
                expect(page.locator('#storage-pack-layout')).to_contain_text('1 個名稱的狀態仍待核對')
                phase_table = page.locator('table.storage-phase-table').filter(has=timeline)
                assert phase_table.evaluate('(node) => getComputedStyle(node).display') == 'table'
                assert timeline.evaluate('(node) => getComputedStyle(node).display') == 'table-row-group'
                assert timeline.locator('tr').first.evaluate('(node) => getComputedStyle(node).display') == 'table-row'
                expect(phase_table.locator('thead')).to_be_visible()
                first_row = timeline.locator('tr').first
                assert first_row.locator('td').last.bounding_box()['width'] > first_row.locator('th').bounding_box()['width']
                assert not page.locator('#storage-operation-schedules').evaluate('(node) => node.open')
                expect(timeline.locator('tr').nth(0)).to_contain_text('18:30')
                expect(timeline.locator('tr').nth(0)).to_contain_text('整階段及後續步驟待估')
                expect(timeline.locator('tr').nth(1)).to_contain_text('24 個來源待確認交接')
                expect(timeline.locator('tr').nth(1)).to_contain_text('18:32')
                expect(timeline.locator('tr').nth(1)).to_contain_text('整階段待估')
                expect(timeline.locator('tr').nth(2)).to_contain_text('不是完成時間')
                focus = page.locator('#storage-operations-focus')
                expect(focus).to_contain_text('等候交鎖')
                expect(focus).to_contain_text('新版已排隊')
                expect(focus).to_contain_text('第 43 次')
                expect(focus).to_contain_text('180／預估 300')
                expect(focus).to_contain_text('本階段估計範圍')
                expect(focus).to_contain_text('19:17')
                expect(focus).to_contain_text('19:20')
                expect(page.locator('#storage-migration-health-results')).to_contain_text('距週轉目標尚差')
                expect(focus).to_contain_text('下次封存程式交接')
                expect(focus).to_contain_text('清點預估')
                expect(page.locator('#storage-migration-health-observed')).to_contain_text('18:32:51')
                expect(page.locator('#storage-migration-health-title')).to_contain_text('含一次性工作')
                assert '18:30' not in focus.inner_text()
                payload['operations']['state'] = 'stale'
                page.evaluate('document.dispatchEvent(new Event("visibilitychange"))')
                expect(timeline.locator('tr').nth(1)).to_contain_text('觀測已過期，暫停估算')
                expect(focus).not_to_contain_text('新版已排隊')
                expect(focus).not_to_contain_text('第 43 次')
                assert '18:30' not in timeline.inner_text()
                assert '18:32' not in timeline.inner_text()
                assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
                assert not errors
                page.close()
        finally:
            browser.close()


def test_data_monitor_features_reads_separate_read_only_snapshot(tmp_path: Path) -> None:
    server = _test_server()
    server.repo_root = tmp_path
    try:
        empty = json.loads(server.data_monitor_features().body)
        assert empty["summary"]["state"] == "waiting_inventory"
        snapshot = tmp_path / "artifacts/live/data_monitor/feature_inventory.json"
        snapshot.parent.mkdir(parents=True)
        snapshot.write_text(json.dumps({
            "schema_version": 1,
            "read_only": True,
            "production_control_possible": False,
            "summary": {"fields": 1},
            "rows": [{"dataset_id": "tw-public:twse_daily_ohlcv", "field": "close"}],
        }), encoding="utf-8")
        payload = json.loads(server.data_monitor_features().body)
        assert payload["rows"] == [{"dataset_id": "tw-public:twse_daily_ohlcv", "field": "close"}]
    finally:
        server.server_close()


def test_data_monitor_feature_page_filters_and_rebuilds_on_source_change(
    tmp_path: Path,
) -> None:
    from scripts.serve_public_dashboards import PublicDashboardHandler, InvalidPublicRequest

    server = _test_server()
    server.repo_root = tmp_path
    snapshot = tmp_path / "artifacts/live/data_monitor/feature_inventory.json"
    snapshot.parent.mkdir(parents=True)
    try:
        missing = json.loads(server.data_monitor_feature_page().body)
        assert missing["summary"]["state"] == "waiting_inventory"
        rows = [
            {"field": name, "dataset_id": "tw:stock", "source_title": "台股",
             "provider": "TWSE", "market_category": "taiwan_equity",
             "market_category_label": "台股"}
            for name in ("close", "volume", "open")
        ]
        payload = {
            "schema_version": 1, "read_only": True,
            "production_control_possible": False,
            "summary": {"fields": 3, "state": "complete"}, "rows": rows,
        }
        snapshot.write_text(json.dumps(payload), encoding="utf-8")
        first = json.loads(server.data_monitor_feature_page(limit=1).body)
        assert first["matching_total"] == 3
        assert len(first["rows"]) == 1
        second = json.loads(server.data_monitor_feature_page(
            offset=1, limit=2, revision=first["revision"],
        ).body)
        assert first["rows"] + second["rows"] == rows
        searched = json.loads(server.data_monitor_feature_page(search="TWSE", limit=2).body)
        assert searched["matching_total"] == 3
        assert len(searched["rows"]) == 2
        assert len(first["filters"]["sources"]) == 1
        payload["rows"] = rows[:2]
        payload["summary"]["fields"] = 2
        snapshot.write_text(json.dumps(payload), encoding="utf-8")
        updated = json.loads(server.data_monitor_feature_page(
            offset=1, limit=2, revision=first["revision"],
        ).body)
        assert updated["reset_required"] is True
        assert updated["offset"] == 0
        assert updated["matching_total"] == 2
        with pytest.raises(InvalidPublicRequest):
            PublicDashboardHandler._feature_page_query("offset=2&limit=2")
        assert PublicDashboardHandler._feature_page_query(
            f"offset=1&revision={updated['revision']}"
        )["offset"] == 1
    finally:
        server.server_close()


def test_feature_first_page_uses_verified_preview_without_full_parse(
    tmp_path: Path,
) -> None:
    from scripts import snapshot_data_refresh_services as snapshot_service
    from stockagent.live.data_monitor_feature_pages import feature_page_preview

    server = _test_server()
    server.repo_root = tmp_path
    snapshot = tmp_path / "artifacts/live/data_monitor/feature_inventory.json"
    snapshot.parent.mkdir(parents=True)
    payload = {
        "schema_version": 1, "read_only": True,
        "production_control_possible": False,
        "summary": {"fields": 2, "state": "complete"},
        "rows": [
            {"field": field, "dataset_id": "tw:stock", "source_title": "台股",
             "provider": "TWSE", "market_category": "taiwan_equity",
             "market_category_label": "台股"}
            for field in ("close", "volume")
        ],
    }
    snapshot.write_text(json.dumps(payload), encoding="utf-8")
    snapshot_service._write_feature_reuse_receipt(
        snapshot, 2, validated_contract=True, preview=feature_page_preview(payload),
    )
    def forbid_full_parse() -> None:
        raise AssertionError("first page must not parse full source")

    server._feature_index = forbid_full_parse
    try:
        first = json.loads(server.data_monitor_feature_page(limit=1).body)
        assert first["matching_total"] == 2
        assert first["rows"] == payload["rows"][:1]
        assert first["has_more"] is True
        assert server._feature_page_index is None
        stale = json.loads(server.data_monitor_feature_page(
            limit=1, revision="0" * 32,
        ).body)
        assert stale["reset_required"] is True
        with pytest.raises(AssertionError, match="first page must not parse full source"):
            server.data_monitor_feature_page(limit=1, search="close")
    finally:
        server.server_close()


def test_feature_small_source_page_uses_bound_projection_or_full_fallback(
    tmp_path: Path,
) -> None:
    from scripts import snapshot_data_refresh_services as snapshot_service
    from stockagent.live.data_monitor_feature_pages import feature_page_projections
    from stockagent.live.data_monitor_feature_receipt import feature_source_pages_path

    server = _test_server()
    server.repo_root = tmp_path
    snapshot = tmp_path / "artifacts/live/data_monitor/feature_inventory.json"
    snapshot.parent.mkdir(parents=True)
    rows = [
        {"field": field, "dataset_id": source, "source_title": source,
         "provider": "TWSE", "market_category": category,
         "market_category_label": category}
        for source, category, field in (
            ("tw:stock", "taiwan_equity", "close"),
            ("tw:stock", "taiwan_equity", "volume"),
            ("crypto:minute", "crypto", "close"),
        )
    ]
    payload = {
        "schema_version": 1, "read_only": True,
        "production_control_possible": False,
        "summary": {"fields": 3, "state": "complete"}, "rows": rows,
    }
    snapshot.write_text(json.dumps(payload), encoding="utf-8")
    preview, pages = feature_page_projections(payload)
    snapshot_service._write_feature_reuse_receipt(
        snapshot, 3, validated_contract=True, preview=preview, source_pages=pages,
    )
    original_full_index = server._feature_index

    def forbid_full_parse() -> None:
        raise AssertionError("small source must not parse the full snapshot")

    server._feature_index = forbid_full_parse
    try:
        page = json.loads(server.data_monitor_feature_page(
            source="tw:stock", limit=1, search="close",
        ).body)
        assert page["matching_total"] == 1
        assert page["rows"] == rows[:1]
        assert page["summary"]["fields"] == 3
        assert page["read_only"] is True
        assert page["production_control_possible"] is False
        stale = json.loads(server.data_monitor_feature_page(
            source="tw:stock", limit=1, offset=1, revision="0" * 32,
        ).body)
        assert stale["reset_required"] is True
        assert stale["offset"] == 0
        assert stale["rows"] == rows[:1]

        sidecar = feature_source_pages_path(snapshot)
        sidecar.write_bytes(sidecar.read_bytes().replace(b'"close"', b'"cloze"'))
        server._feature_source_pages = None
        with pytest.raises(AssertionError, match="must not parse"):
            server.data_monitor_feature_page(source="tw:stock", limit=1)
        server._feature_index = original_full_index
        fallback = json.loads(server.data_monitor_feature_page(
            source="tw:stock", limit=1,
        ).body)
        assert fallback["rows"] == rows[:1]

        payload["rows"] = rows[:1]
        payload["summary"]["fields"] = 1
        snapshot.write_text(json.dumps(payload), encoding="utf-8")
        changed = json.loads(server.data_monitor_feature_page(
            source="tw:stock", limit=5, revision=page["revision"],
        ).body)
        assert changed["reset_required"] is True
        assert changed["matching_total"] == 1
        assert changed["rows"] == rows[:1]
    finally:
        server.server_close()


def test_data_monitor_features_preserves_validated_compact_source_bytes(tmp_path: Path) -> None:
    server = _test_server()
    server.repo_root = tmp_path
    try:
        snapshot = tmp_path / "artifacts/live/data_monitor/feature_inventory.json"
        snapshot.parent.mkdir(parents=True)
        body = b'{"schema_version":1,"read_only":true,"production_control_possible":false,"rows":[],"summary":{"fields":0}}\n'
        snapshot.write_bytes(body)
        assert server.data_monitor_features().body == body
        assert server.data_monitor_features().body == body
        snapshot.write_bytes(body.replace(b'"fields":0', b'"fields":1'))
        assert json.loads(server.data_monitor_features().body)["summary"]["fields"] == 1
        snapshot.write_bytes(body.replace(b'"fields":0', b'"fields":NaN'))
        with pytest.raises(ValueError, match="non-finite JSON"):
            server.data_monitor_features()
    finally:
        server.server_close()


def test_factored_feature_gateway_pages_and_explicit_full_export(tmp_path, monkeypatch):
    from stockagent.live.data_monitor_feature_projection import FeatureProjectionStore
    from stockagent.live.data_monitor_dashboard import build_data_monitor_feature_inventory, _feature_source_metadata
    from stockagent.live.data_monitor_inventory import FeatureDataset
    server = _test_server()
    server.repo_root = tmp_path
    snapshot = tmp_path/'artifacts/live/data_monitor/feature_inventory.json'
    status = {'generated_at_utc':'2026-11-14T12:00:00+08:00','sources':[
        dict(id='owner',title='台股',provider='FinLab',market_category='taiwan_equity')]}
    dataset = FeatureDataset('owner',1,1,'a'*32,{}, {},dict(first=None,last=None,bounds_state='unavailable'))
    rows = dataset._render_rows({'close':dict(types={'double'},files_with_field=1,rows_with_field=2,
                                            non_null_known_files=1,verified_non_null=1)})
    expected = build_data_monitor_feature_inventory(tmp_path,monitor_status=status,inventory=dict(
        rows=rows,datasets_total=1,datasets_with_schema=1,files_total=1,files_with_schema=1,state='verified',basis='test'))
    context = dict(dataset_id='owner',fields=1,files_total=1,valid_files=1,source_observation_root='a'*32,
                   first=None,last=None,bounds_state='unavailable',
                   metadata=list(_feature_source_metadata({'owner':status['sources'][0]},'owner')))
    try:
        with FeatureProjectionStore(snapshot) as store:
            store.publish({k:v for k,v in expected.items() if k!='rows'}, {'owner':context}, {'owner':(rows,[])},abi='test')
        monkeypatch.setattr(server,'_feature_index',lambda:pytest.fail('legacy full feature index'))
        page=json.loads(server.data_monitor_feature_page(limit=1,source='owner').body)
        assert page['rows']==expected['rows'] and page['matching_total']==1
        assert json.loads(server.data_monitor_features().body)==expected
        assert snapshot.stat().st_size < 1024
    finally:
        server.server_close()


def test_feature_response_cache_retires_obsolete_generations_and_rejects_late_completion(tmp_path):
    from scripts.serve_public_dashboards import metadata_signature
    server=_test_server();server.repo_root=tmp_path
    snapshot=tmp_path/'artifacts/live/data_monitor/feature_inventory.json'
    snapshot.parent.mkdir(parents=True)
    def publish(n):
        sibling=snapshot.with_suffix('.new')
        sibling.write_text(json.dumps({'schema_version':1,'read_only':True,
            'production_control_possible':False,'summary':{'fields':1},'rows':[{'value':n}]}))
        sibling.replace(snapshot)
    try:
        publish(1);old_key=f'data-monitor-features:{metadata_signature(snapshot.stat())}'
        old_response=server.data_monitor_features()
        publish(2);new_response=server.data_monitor_features()
        new_key=f'data-monitor-features:{metadata_signature(snapshot.stat())}'
        assert [k for k in server._cache if k.startswith('data-monitor-features:')]==[new_key]
        # An old in-flight caller keeps its coherent bytes, but its late store
        # cannot evict the currently reachable generation or retain old bytes.
        server._store_cached_response(old_key,old_response,45.)
        assert [k for k in server._cache if k.startswith('data-monitor-features:')]==[new_key]
        assert json.loads(old_response.body)['rows']==[{'value':1}]
        assert server.data_monitor_features() is new_response
        assert server.cache_residency()['resident_bytes']==sum(
            row.response.resident_bytes for row in server._cache.values())
    finally:server.server_close()


def test_data_monitor_features_uses_matching_producer_receipt_without_full_parse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from scripts import serve_public_dashboards as public_module

    snapshot = tmp_path / "artifacts/live/data_monitor/feature_inventory.json"
    snapshot.parent.mkdir(parents=True)
    body = (
        b'{"schema_version":1,"read_only":true,'
        b'"production_control_possible":false,"rows":[{"field":"close"}]}'
        b"\n"
    )
    snapshot.write_bytes(body)
    snapshot_service._write_feature_reuse_receipt(snapshot, 1)
    original_loads = json.loads

    def loads_without_full_source(data, *args, **kwargs):
        if data == body:
            raise AssertionError("trusted feature snapshot was fully parsed")
        return original_loads(data, *args, **kwargs)

    monkeypatch.setattr(public_module.json, "loads", loads_without_full_source)
    server = _test_server()
    server.repo_root = tmp_path
    try:
        assert server.data_monitor_features().body == body
        # A modified source cannot ride an old receipt and must fail closed.
        snapshot.write_bytes(body.replace(b'"read_only":true', b'"read_only":false'))
        with pytest.raises(ValueError, match="not read-only"):
            server.data_monitor_features()
    finally:
        server.server_close()


def test_data_monitor_status_prefers_materialized_public_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    server = _test_server()
    server.repo_root = tmp_path
    snapshot = tmp_path / "artifacts/live/data_monitor/public_status.json"
    snapshot.parent.mkdir(parents=True)
    snapshot.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "generated_at_utc": "2026-09-02T00:00:00+00:00",
                "health": "active",
                "read_only": True,
                "production_control_possible": False,
                "summary": {"registered_items": 7},
                "sources": [{"id": "materialized"}],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "scripts.serve_public_dashboards.build_data_monitor_public_status",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("request path must not rebuild the full monitor")
        ),
    )
    try:
        payload = json.loads(server.data_monitor_status().body)
        assert payload["summary"]["registered_items"] == 7
        assert payload["sources"] == [{"id": "materialized"}]
    finally:
        server.server_close()


def test_tw_status_wall_clock_boundary_reuses_same_content_revision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = _test_server()
    calls = 0
    server.tw_revision = lambda: server.cached_local_json(  # type: ignore[method-assign]
        cache_key="revision-fixture",
        ttl_seconds=60.0,
        cache_control="no-store",
        builder=lambda: {"revision_token": "material-7"},
    )

    def build_snapshot(**_kwargs: object) -> dict[str, object]:
        nonlocal calls
        calls += 1
        return {
            "simulation_only": True,
            "production_order_possible": False,
            "modes": [],
        }

    monkeypatch.setattr(
        "scripts.serve_public_dashboards.build_dashboard_snapshot",
        build_snapshot,
    )
    try:
        monkeypatch.setattr("scripts.serve_public_dashboards.time.time", lambda: 59.9)
        first = server.tw_status()
        monkeypatch.setattr("scripts.serve_public_dashboards.time.time", lambda: 60.1)
        second = server.tw_status()
        assert first.body == second.body
        assert calls == 1
    finally:
        server.server_close()


@pytest.mark.parametrize("product", ["tw", "overnight"])
@pytest.mark.parametrize("advance", ["before_admission", "during_build"])
def test_status_revision_is_bound_to_the_actual_committed_snapshot(monkeypatch, product, advance):
    server = _test_server()
    version = [1]
    reads = []
    builds = []

    def revision_reader():
        reads.append(version[0])
        current = version[0]
        if advance == "before_admission" and len(reads) == 1:
            version[0] = 2  # The query was queued behind a previous build.
        return server.cached_local_json(
            cache_key=f"fixture-{product}-{current}", ttl_seconds=60, cache_control="no-store",
            builder=lambda: {"revision_token": f"{current}:history:quotes",
                "engine_revision_token": str(current), "content_revision": current,
                "engine_generation": "one-run", "history_revision": "history"})

    def snapshot(**kwargs):
        assert kwargs["require_committed_revision"] is True
        current = version[0]
        builds.append(current)
        if advance == "during_build" and len(builds) == 1:
            version[0] = 2
        return {"simulation_only": True, "production_order_possible": False,
            "service_sync": {"revision_token": str(current), "content_revision": current,
                "engine_generation": "one-run"},
            "modes": [{"market": f"mode-{index}", "session_date": "2026-10-22",
                       "signal_id": f"s-{index}-{current}"}
                      for index in range(6)]}

    setattr(server, f"{product}_revision", revision_reader)
    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot", snapshot)
    try:
        payload = json.loads(getattr(server, f"{product}_status")().body)
        assert payload["service_sync"]["revision_token"] == "2:history:quotes"
        assert payload["service_sync"]["content_revision"] == 2
        assert all(row["public_signal_key"] == public_paper_signal_key({
            "market": row["market"], "session_date": "2026-10-22",
            "signal_id": f"s-{index}-2"}) for index, row in enumerate(payload["modes"]))
        assert builds == ([2] if advance == "before_admission" else [1, 2])
        prefix = "tw-status:" if product == "tw" else "overnight-status:"
        keys = [key for key in server._cache if key.startswith(prefix)]
        assert keys and all("2:history:quotes" in key for key in keys)
    finally:
        server.server_close()


def test_only_newer_engine_commit_requires_every_independent_identity():
    from scripts.serve_public_dashboards import PublicDashboardServer
    before = {"engine_generation": "run", "history_revision": "history", "public_quote_revision": "quotes",
              "enabled_markets": ["a", "b"], "session_clock": {"display_session_date": "2026-11-09"},
              "content_revision": 10, "state_revision": 20, "engine_revision_token": "10:readiness:date"}
    after = before | {"content_revision": 11, "state_revision": 21, "engine_revision_token": "11:readiness:date"}
    assert PublicDashboardServer._only_newer_engine_commit(before, after)
    for changes in ({"engine_generation": "different"}, {"history_revision": "different"},
                    {"public_quote_revision": "different"}, {"enabled_markets": ["a"]},
                    {"session_clock": {"display_session_date": "2026-11-10"}},
                    {"content_revision": 9}, {"state_revision": 19}, {"state_revision": 20},
                    {"engine_revision_token": "11:changed-readiness:date"},
                    {"engine_revision_token": "100:readiness:date"}, {"state_revision": True}):
        assert not PublicDashboardServer._only_newer_engine_commit(before, after | changes)
    assert not PublicDashboardServer._only_newer_engine_commit(before, {"content_revision": 11})


@pytest.mark.parametrize("retryable", [True, False])
def test_dated_status_retries_a_generation_race_but_not_a_real_io_failure(monkeypatch, retryable):
    from stockagent.live.tw_day_trade_dashboard import DashboardSnapshotChanged

    server = _test_server()
    reads = []
    server.tw_revision = lambda: server.cached_local_json(
        cache_key="revision-fixture", ttl_seconds=60, cache_control="no-store",
        builder=lambda: {"revision_token": "head-a"},
    )
    def build_snapshot(**opts):
        reads.append(opts["session_date"])
        if len(reads) == 1:
            if retryable:
                raise DashboardSnapshotChanged("dashboard ledger changed before index handoff")
            raise PermissionError("ledger cannot be opened")
        return {"simulation_only": True, "production_order_possible": False,
                "modes": [], "session_date": opts["session_date"]}
    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot", build_snapshot)
    try:
        if retryable:
            payload = json.loads(server.tw_status("2026-11-30").body)
            assert reads == ["2026-11-30", "2026-11-30"]
            assert payload["session_date"] == "2026-11-30"
        else:
            with pytest.raises(PermissionError):
                server.tw_status("2026-11-30")
            assert reads == ["2026-11-30"]
            assert not any(key.startswith("tw-status:") for key in server._cache)
    finally:
        server.server_close()


def test_status_admits_only_proven_captured_as_of_snapshot_after_newer_commit():
    server = _test_server()
    before = {"engine_generation": "run", "history_revision": "history", "public_quote_revision": "quotes",
              "enabled_markets": ["a"], "session_clock": {"display_session_date": "2026-11-09"},
              "content_revision": 10, "state_revision": 20, "engine_revision_token": "10:readiness:date",
              "revision_token": "10:readiness:date:history:quotes"}
    after = before | {"content_revision": 11, "state_revision": 21,
                      "engine_revision_token": "11:readiness:date",
                      "revision_token": "11:readiness:date:history:quotes"}
    sequence = iter([before, after])

    def reader():
        value = next(sequence)
        return server.cached_local_json(cache_key=f"revision-{value['state_revision']}", ttl_seconds=0,
            cache_control="no-store", builder=lambda: value)

    def builder():
        return {"_verified_captured_commit": True, "modes": [], "service_sync": {
            "revision_token": before["engine_revision_token"], "engine_generation": "run",
            "state_revision": 20, "content_revision": 10}}

    try:
        result = json.loads(server._committed_status_response(revision_reader=reader,
            cache_key=lambda r: "captured:" + r["revision_token"], builder=builder).body)
        assert "_verified_captured_commit" not in result
        assert result["service_sync"]["snapshot_as_of_superseded"] is True
        assert result["service_sync"]["state_revision"] == 20
        assert result["service_sync"]["content_revision"] == 10
        assert result["service_sync"]["revision_token"] == before["revision_token"]
    finally:
        server.server_close()


@pytest.mark.parametrize("independent_changed", [False, True])
def test_status_rekeys_exact_newer_capture_without_rescanning_or_caching_old_key(independent_changed):
    server = _test_server()
    before = {"engine_generation": "run", "history_revision": "history", "public_quote_revision": "quotes",
              "enabled_markets": ["a"], "session_clock": {"display_session_date": "2026-12-03"},
              "content_revision": 10, "state_revision": 20, "engine_revision_token": "10:readiness:date",
              "revision_token": "10:readiness:date:history:quotes"}
    price_revision = "updated" if independent_changed else "quotes"
    after = before | {"content_revision": 11, "state_revision": 21,
                      "public_quote_revision": price_revision, "engine_revision_token": "11:readiness:date",
                      "revision_token": f"11:readiness:date:history:{price_revision}"}
    reads, builds = [], []

    def reader():
        reads.append(len(reads))
        value = before if len(reads) == 1 else after
        return server.cached_local_json(cache_key=f"revision-{value['state_revision']}", ttl_seconds=0,
            cache_control="no-store", builder=lambda: value)

    def builder():
        builds.append(1)
        return {"_verified_captured_commit": True, "modes": [], "service_sync": {
            "revision_token": after["engine_revision_token"], "engine_generation": "run",
            "state_revision": 21, "content_revision": 11}}

    try:
        result = json.loads(server._committed_status_response(revision_reader=reader,
            cache_key=lambda r: "captured:" + r["revision_token"], builder=builder).body)
        assert result["service_sync"]["revision_token"] == after["revision_token"]
        assert result["service_sync"]["public_quote_revision"] == price_revision
        assert len(builds) == (2 if independent_changed else 1)
        assert "captured:" + before["revision_token"] not in server._cache
        assert "captured:" + after["revision_token"] in server._cache
    finally:
        server.server_close()


@pytest.mark.parametrize("product", ["tw", "overnight"])
@pytest.mark.parametrize("expired", [False, True])
def test_status_owner_restart_cannot_reuse_prior_owner_with_same_content(monkeypatch, product, expired):
    server = _test_server()
    generation = ["first-run"]
    builds = []

    def reader():
        current = generation[0]
        return server.cached_local_json(cache_key=f"owner-fixture-{current}", ttl_seconds=60,
            cache_control="no-store", builder=lambda: {"revision_token":"unchanged:history:quotes",
                "engine_revision_token":"unchanged", "content_revision":7, "engine_generation":current})

    def snapshot(**kwargs):
        builds.append(generation[0])
        return {"simulation_only":True, "production_order_possible":False, "modes":[],
            "service_sync":{"revision_token":"unchanged", "content_revision":7,
                "engine_generation":generation[0]}}

    setattr(server, f"{product}_revision", reader)
    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot", snapshot)
    try:
        first = getattr(server, f"{product}_status")()
        assert json.loads(first.body)["service_sync"]["engine_generation"] == "first-run"
        if expired:
            for key, entry in server._cache.items():
                if key.startswith(f"{product if product == 'tw' else 'overnight'}-status:"):
                    entry.expires_at = time.monotonic() - 1
        generation[0] = "second-run"
        second = getattr(server, f"{product}_status")()
        assert json.loads(second.body)["service_sync"]["engine_generation"] == "second-run"
        assert builds == ["first-run", "second-run"]
    finally:
        server.server_close()


@pytest.mark.parametrize("product", ["tw", "overnight"])
def test_status_retries_owner_restart_during_build_even_if_content_token_is_unchanged(monkeypatch, product):
    server = _test_server()
    generation = ["first-run"]
    builds = []

    def reader():
        current = generation[0]
        return server.cached_local_json(cache_key=f"restart-fixture-{current}", ttl_seconds=60,
            cache_control="no-store", builder=lambda: {"revision_token":"unchanged:history:quotes",
                "engine_revision_token":"unchanged", "content_revision":7, "engine_generation":current})

    def snapshot(**kwargs):
        current = generation[0]
        builds.append(current)
        generation[0] = "second-run"
        return {"simulation_only":True, "production_order_possible":False, "modes":[],
            "service_sync":{"revision_token":"unchanged", "content_revision":7, "engine_generation":current}}

    setattr(server, f"{product}_revision", reader)
    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot", snapshot)
    try:
        response = getattr(server, f"{product}_status")()
        assert json.loads(response.body)["service_sync"]["engine_generation"] == "second-run"
        assert builds == ["first-run", "second-run"]
    finally:
        server.server_close()


@pytest.mark.parametrize("product", ["tw", "overnight"])
@pytest.mark.parametrize("failure", ["wrong_snapshot", "continuous_commits"])
def test_status_revision_races_are_bounded_and_never_cached(monkeypatch, product, failure):
    from stockagent.live.tw_day_trade_dashboard import DashboardSnapshotChanged

    server = _test_server()
    version = [1]
    builds = []

    def reader():
        current = version[0]
        return server.cached_local_json(cache_key=f"fixture-{current}", ttl_seconds=60,
            cache_control="no-store", builder=lambda: {
                "revision_token": str(current), "engine_revision_token": str(current),
                "engine_generation": "one-run", "content_revision": current})

    def snapshot(**_kwargs):
        current = version[0]
        builds.append(current)
        if failure == "continuous_commits":
            version[0] += 1
        return {"simulation_only": True, "production_order_possible": False, "modes": [],
            "service_sync": {"revision_token": str(current + (failure == "wrong_snapshot")),
                "content_revision": current, "engine_generation": "one-run"}}

    setattr(server, f"{product}_revision", reader)
    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot", snapshot)
    try:
        with pytest.raises(DashboardSnapshotChanged):
            getattr(server, f"{product}_status")()
        assert len(builds) == 2  # No unbounded busy retry under continuous commits.
        assert not any(key.startswith(("tw-status:", "overnight-status:")) for key in server._cache)
    finally:
        server.server_close()


def test_tw_history_revision_tracks_marks_without_engine_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = _test_server()
    server.repo_root = tmp_path
    folder = tmp_path / "artifacts/live/tw_day_trade_simulation"
    folder.mkdir(parents=True)
    sources = tuple(folder / name for name in ("service_sync.json", "service_sync_durable_ack.json",
        "status.json", "diagnostic.json", "preopen_readiness.json", "marks.jsonl", "benchmark_marks.jsonl", "benchmark_history.json"))
    server.update_hub.paths["tw"] = sources
    monkeypatch.setattr(
        "scripts.serve_public_dashboards.build_dashboard_revision",
        lambda **_kwargs: {
            "revision_token": "engine-7",
            "content_revision": 7,
            "simulation_only": True,
        },
    )
    monkeypatch.setattr(
        "scripts.serve_public_dashboards.build_dashboard_snapshot",
        lambda **_kwargs: {
            "simulation_only": True,
            "production_order_possible": False,
            "modes": [],
            "service_sync": {"revision_token": "engine-7", "content_revision": 7},
        },
    )
    try:
        before = json.loads(server.tw_revision().body)
        status = json.loads(server.tw_status().body)
        assert status["service_sync"]["history_revision"] == before["history_revision"]
        assert status["service_sync"]["revision_token"] == before["revision_token"]
        sources[4].write_text("unrelated preopen diagnostics\n", encoding="utf-8")
        server.update_hub.paths["tw"] = tuple(reversed(sources))
        unrelated = json.loads(server.tw_revision().body)
        assert unrelated["history_revision"] == before["history_revision"]
        sources[5].write_text("one minute\n", encoding="utf-8")
        after = json.loads(server.tw_revision().body)
        assert after["history_revision"] != before["history_revision"]
        assert after["revision_token"] != before["revision_token"]
        sources[7].write_text("replaced benchmark history\n", encoding="utf-8")
        final = json.loads(server.tw_revision().body)
        assert final["history_revision"] != after["history_revision"]
    finally:
        server.server_close()


def test_history_cache_token_ignores_status_only_revisions(tmp_path: Path) -> None:
    server = _test_server()
    server.repo_root = tmp_path
    revision = {"revision_token": "status-1", "history_revision": "marks-1"}
    server.tw_revision = lambda: server.cached_local_json(  # type: ignore[method-assign]
        cache_key=f"revision-{revision['revision_token']}",
        ttl_seconds=60,
        cache_control="no-store",
        builder=lambda: revision,
    )
    try:
        source_token = server.content_token(history_only=True)
        status_token = server.content_token()
        revision["revision_token"] = "status-2"
        assert server.content_token(history_only=True) == source_token
        assert server.content_token() != status_token
        revision["history_revision"] = "marks-2"
        revision["revision_token"] = "status-3"
        assert server.content_token(history_only=True) != source_token
    finally:
        server.server_close()


def test_tw_status_new_revision_returns_verified_stale_while_rebuilding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = _test_server()
    revision = {"token": "revision-1"}
    build_started = threading.Event()
    release_build = threading.Event()
    calls = 0
    server.tw_revision = lambda: server.cached_local_json(  # type: ignore[method-assign]
        cache_key=f"revision-{revision['token']}",
        ttl_seconds=60.0,
        cache_control="no-store",
        builder=lambda: {"revision_token": revision["token"]},
    )

    def build_snapshot(**_kwargs: object) -> dict[str, object]:
        nonlocal calls
        calls += 1
        if calls == 2:
            build_started.set()
            assert release_build.wait(1.0)
        return {
            "health": revision["token"],
            "simulation_only": True,
            "production_order_possible": False,
            "modes": [],
        }

    monkeypatch.setattr(
        "scripts.serve_public_dashboards.build_dashboard_snapshot",
        build_snapshot,
    )
    try:
        first = server.tw_status()
        revision["token"] = "revision-2"
        started = time.monotonic()
        stale = server.tw_status()
        elapsed = time.monotonic() - started
        assert stale.body == first.body
        assert elapsed < 0.1
        assert build_started.wait(1.0)
        release_build.set()
        deadline = time.monotonic() + 1.0
        while not any(key.startswith("tw-status:latest:revision-2:registry:") for key in server._cache):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        refreshed = json.loads(server.tw_status().body)
        assert refreshed["health"] == "revision-2"
        assert calls == 2
    finally:
        release_build.set()
        server.server_close()


def test_revision_burst_coalesces_to_latest_without_concurrent_query_rebuilds():
    """Changing source generations must not fan out the same expensive query."""
    server = _test_server()
    prefix = "tw-status:2026-10-23:"
    entered, release, finished = threading.Event(), threading.Event(), threading.Event()
    lock = threading.Lock()
    calls, active, peak = [], 0, 0

    def rebuild(index):
        def build():
            nonlocal active, peak
            with lock:
                calls.append(index)
                active += 1
                peak = max(peak, active)
            try:
                entered.set()
                assert release.wait(5)
                return server.cached_local_json(
                    cache_key=f"{prefix}{index}", ttl_seconds=55,
                    stale_grace_seconds=120, cache_control="no-store",
                    builder=lambda: {"revision": index})
            finally:
                with lock:
                    active -= 1
                if index == 32:
                    finished.set()
        return build

    try:
        original = server.cached_local_json(
            cache_key=prefix + "0", ttl_seconds=55, stale_grace_seconds=120,
            cache_control="no-store", builder=lambda: {"revision": 0})
        for index in range(1, 33):
            response = server._revision_stale_or_build(
                cache_prefix=prefix, cache_key=prefix + str(index),
                revision_token=str(index), builder=rebuild(index))
            assert response.body == original.body
            if index == 1:
                assert entered.wait(2)
        # A duplicate older in-flight request must not replace latest pending.
        server._revision_stale_or_build(
            cache_prefix=prefix, cache_key=prefix + "1",
            revision_token="1", builder=rebuild(1))
        release.set()
        assert finished.wait(5)
        with lock:
            assert peak == 1
            assert calls == [1, 32]
        assert json.loads(server._cache[prefix + "32"].response.body) == {"revision": 32}
    finally:
        release.set()
        server.server_close()


def test_revision_query_coalescing_keeps_dates_independent():
    server = _test_server()
    entered = [threading.Event(), threading.Event()]
    release = threading.Event()
    try:
        for index, day in enumerate(("2026-10-22", "2026-10-23")):
            prefix = f"tw-status:{day}:"
            original = server.cached_local_json(
                cache_key=prefix + "old", ttl_seconds=55,
                cache_control="no-store", builder=lambda d=day: {"day": d})

            def build(i=index, d=day, p=prefix):
                entered[i].set()
                assert release.wait(5)
                return server.cached_local_json(
                    cache_key=p + "new", ttl_seconds=55,
                    cache_control="no-store", builder=lambda: {"day": d, "new": True})

            response = server._revision_stale_or_build(
                cache_prefix=prefix, cache_key=prefix + "new",
                revision_token="new", builder=build)
            assert response.body == original.body
        assert all(event.wait(2) for event in entered)
    finally:
        release.set()
        server.server_close()


def test_revision_rebuild_failure_retains_view_drains_latest_and_allows_retry(capsys):
    server = _test_server()
    prefix = "tw-status:failure-fixture:"
    entered, release, completed = threading.Event(), threading.Event(), threading.Event()
    try:
        original = server.cached_local_json(
            cache_key=prefix + "0", ttl_seconds=55, cache_control="no-store",
            builder=lambda: {"revision": 0})

        def broken():
            entered.set()
            assert release.wait(5)
            raise OSError("ledger changed during indexed read\nprivate diagnostic")

        def replacement():
            response = server.cached_local_json(
                cache_key=prefix + "2", ttl_seconds=55, cache_control="no-store",
                builder=lambda: {"revision": 2})
            completed.set()
            return response

        assert server._revision_stale_or_build(
            cache_prefix=prefix, cache_key=prefix + "1", revision_token="1",
            builder=broken).body == original.body
        assert entered.wait(2)
        assert server._revision_stale_or_build(
            cache_prefix=prefix, cache_key=prefix + "2", revision_token="2",
            builder=replacement).body == original.body
        release.set()
        assert completed.wait(5)
        deadline = time.monotonic() + 2
        while prefix in server._revision_active:
            assert time.monotonic() < deadline
            time.sleep(.005)
        assert prefix not in server._revision_pending
        assert json.loads(server._cache[prefix + "2"].response.body)["revision"] == 2
        private_log = capsys.readouterr().err
        assert 'error=OSError detail={"errno": null' in private_log
        assert "changed during indexed read\\nprivate diagnostic" in private_log
        timings = [row for line in private_log.splitlines() if "revision_timing " in line
                   if (row := json.loads(line.split("revision_timing ", 1)[1]))["query"] == prefix]
        assert [row["ready"] for row in timings] == [False, True]
        assert all(row["build_ms"] >= 0 and row["queue_ms"] >= 0 for row in timings)
        assert all(row["clock_basis"] == "gateway_monotonic_not_acquisition_or_paper_fill"
                   for row in timings)
        # The failed key was not poisoned or cached as a successful response.
        assert prefix + "1" not in server._cache
        assert server._revision_stale_or_build(
            cache_prefix=prefix, cache_key=prefix + "1", revision_token="1",
            builder=lambda: server.cached_local_json(
                cache_key=prefix + "1", ttl_seconds=55, cache_control="no-store",
                builder=lambda: {"revision": 1})).body != b""
        while prefix in server._revision_active or prefix + "1" not in server._cache:
            assert time.monotonic() < deadline
            time.sleep(.005)
    finally:
        release.set()
        server.server_close()


def test_revision_log_sink_failure_cannot_pin_the_query(monkeypatch):
    from scripts import serve_public_dashboards as gateway
    server = _test_server()
    prefix = "tw-status:log-failure:"
    try:
        server.cached_local_json(cache_key=prefix + "old", ttl_seconds=55,
            cache_control="no-store", builder=lambda: {"old": True})

        def unavailable_log(_message):
            raise OSError("log sink unavailable")

        monkeypatch.setattr(gateway.sys, "stderr", SimpleNamespace(write=unavailable_log))
        server._revision_stale_or_build(cache_prefix=prefix, cache_key=prefix + "new",
            revision_token="new", builder=lambda: server.cached_local_json(
                cache_key=prefix + "new", ttl_seconds=55, cache_control="no-store",
                builder=lambda: {"new": True}))
        deadline = time.monotonic() + 2
        while prefix in server._revision_active:
            assert time.monotonic() < deadline
            time.sleep(.005)
        assert json.loads(server._cache[prefix + "new"].response.body) == {"new": True}
        assert server.traffic_observer._cache_lifetime["revision_log_failed"] == 1
    finally:
        server.server_close()


def test_expired_stale_view_waits_for_its_query_owner_and_never_crosses_the_bound():
    from concurrent.futures import ThreadPoolExecutor
    server = _test_server()
    prefix = "tw-status:expired-bound:"
    entered, release, cold_entered = threading.Event(), threading.Event(), threading.Event()
    try:
        server.cached_local_json(cache_key=prefix + "old", ttl_seconds=55,
            cache_control="no-store", builder=lambda: {"revision": 0})

        def first():
            entered.set()
            assert release.wait(5)
            return server.cached_local_json(cache_key=prefix + "1", ttl_seconds=55,
                cache_control="no-store", builder=lambda: {"revision": 1})

        def cold():
            cold_entered.set()
            return server.cached_local_json(cache_key=prefix + "2", ttl_seconds=55,
                cache_control="no-store", builder=lambda: {"revision": 2})

        server._revision_stale_or_build(cache_prefix=prefix, cache_key=prefix + "1",
            revision_token="1", builder=first)
        assert entered.wait(2)
        server._cache[prefix + "old"].stale_until = time.monotonic() - 1
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(server._revision_stale_or_build,
                cache_prefix=prefix, cache_key=prefix + "2", revision_token="2", builder=cold)
            try:
                assert not cold_entered.wait(.05)
                assert not pending.done()
            finally:
                release.set()
            assert json.loads(pending.result(timeout=5).body) == {"revision": 2}
    finally:
        release.set()
        server.server_close()


def test_tw_status_expired_current_revision_uses_the_same_query_refresh_owner(monkeypatch):
    server = _test_server()
    entered, release = threading.Event(), threading.Event()
    calls = []
    server.tw_revision = lambda: server.cached_local_json(
        cache_key="ttl-current-generation", ttl_seconds=60, cache_control="no-store",
        builder=lambda: {"revision_token": "current"})

    def build_snapshot(**kwargs):
        calls.append(True)
        if len(calls) > 1:
            entered.set()
            assert release.wait(5)
        return {"simulation_only": True, "production_order_possible": False, "modes": []}

    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot", build_snapshot)
    try:
        original = server.tw_status()
        key = next(k for k in server._cache if k.startswith("tw-status:"))
        server._cache[key].expires_at = time.monotonic() - 1
        for _ in range(16):
            assert server.tw_status().body == original.body
        assert entered.wait(2)
        assert len(calls) == 2
        assert not server._refreshing  # No nested per-key TTL refresh thread.
        assert len(server._revision_active) == 1
    finally:
        release.set()
        server.server_close()


def test_tw_status_registry_generation_invalidates_cache_without_engine_commit(tmp_path, monkeypatch):
    server = _test_server()
    registry_root = tmp_path / "official_registry"
    registry_root.mkdir()
    monkeypatch.setenv("STOCKAGENT_TW_TRADING_UNIVERSE_ROOT", str(registry_root))
    server.tw_revision = lambda: server.cached_local_json(
        cache_key="stable-engine-revision", ttl_seconds=60, cache_control="no-store",
        builder=lambda: {"revision_token": "engine-unchanged"})
    calls = []
    def build_snapshot(**_kwargs):
        calls.append(True)
        return {"simulation_only": True, "production_order_possible": False, "modes": []}
    monkeypatch.setattr("scripts.serve_public_dashboards.build_dashboard_snapshot", build_snapshot)
    try:
        server.tw_status()
        before = {key for key in server._cache if key.startswith("tw-status:")}
        from stockagent.data.tw_current_trading_universe import receipt_path, TAIPEI
        from datetime import datetime
        receipt_path(datetime.now(TAIPEI).date().isoformat()).write_text('{"new_source_generation": true}')
        server.tw_status()
        deadline = time.monotonic() + 1.0
        # Entering the asynchronous builder is not a cache-commit receipt.
        # Observe the publication itself before asserting generation change.
        while True:
            with server._cache_lock:
                after = {key for key in server._cache if key.startswith("tw-status:")}
            if any(key not in before for key in after):
                break
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert len(calls) == 2
    finally:
        server.server_close()


def test_tw_status_never_reuses_yesterday_cache_after_rollover(monkeypatch):
    server = _test_server()
    day = ["2026-09-08"]
    server.tw_revision = lambda: server.cached_local_json(
        cache_key=f"rollover-fixture-{day[0]}",
        ttl_seconds=60,
        cache_control="no-store",
        builder=lambda: {
            "revision_token": day[0],
            "session_clock": {"display_session_date": day[0]},
        },
    )
    monkeypatch.setattr(
        "scripts.serve_public_dashboards.build_dashboard_snapshot",
        lambda **kw: {
            "simulation_only": True,
            "production_order_possible": False,
            "modes": [],
            "session_date": day[0],
        },
    )
    try:
        assert json.loads(server.tw_status().body)["session_date"] == "2026-09-08"
        day[0] = "2026-09-09"
        assert json.loads(server.tw_status().body)["session_date"] == "2026-09-09"
    finally:
        server.server_close()


def test_public_gateway_protocol_is_read_only_fail_closed_and_hardened() -> None:
    server = _test_server()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = HTTPConnection("127.0.0.1", server.server_address[1], timeout=3)
    try:
        connection.request("GET", "/healthz")
        response = connection.getresponse()
        assert response.status == 200
        assert json.loads(response.read()) == {"health": "ok"}
        assert response.getheader("Content-Security-Policy") is not None
        assert "script-src-attr 'none'" in response.getheader("Content-Security-Policy")
        policy = response.getheader("Content-Security-Policy")
        nonce = re.search(r"'nonce-([A-Za-z0-9_-]{32})'", policy)
        assert nonce and "'unsafe-inline'" not in policy
        assert response.getheader("Origin-Agent-Cluster") == "?1"
        assert response.getheader("X-Permitted-Cross-Domain-Policies") == "none"

        connection.request("POST", "/", body=b"")
        response = connection.getresponse()
        assert response.status == 405
        assert response.getheader("Allow") == "GET, HEAD"
        assert json.loads(response.read()) == {"error": "method_not_allowed"}
        second_policy = response.getheader("Content-Security-Policy")
        second_nonce = re.search(r"'nonce-([A-Za-z0-9_-]{32})'", second_policy)
        assert second_nonce and nonce.group(1) != second_nonce.group(1)

        connection.request("GET", "/.env")
        response = connection.getresponse()
        assert response.status == 404
        assert json.loads(response.read()) == {"error": "not_found"}

        connection.request("GET", "/tw-day-trade/api/history?range=invalid")
        response = connection.getresponse()
        assert response.status == 400
        assert json.loads(response.read()) == {"error": "invalid_request"}

        connection.request("GET", "/tw-day-trade/api/public-data-status")
        response = connection.getresponse()
        assert response.status == 200
        tw_public = json.loads(response.read())
        assert tw_public["scope"] == "tw_public_official_sources"
        assert tw_public["read_only"] is True
        assert tw_public["production_control_possible"] is False

        server.data_monitor_status = lambda: (_ for _ in ()).throw(
            ValueError("private internal detail")
        )
        connection.request("GET", "/data-monitor/api/status")
        response = connection.getresponse()
        assert response.status == 503
        assert json.loads(response.read()) == {
            "health": "unavailable",
            "error": "temporarily_unavailable",
        }

        for _ in range(3):
            connection.request("GET", "/unknown/api/path")
            response = connection.getresponse()
            assert response.status == 404
            assert json.loads(response.read()) == {"error": "not_found"}

        connection.request("GET", "/traffic/api/status")
        response = connection.getresponse()
        assert response.status == 200
        traffic = json.loads(response.read())
        assert traffic["read_only"] is True
        assert traffic["production_control_possible"] is False
        assert traffic["limits"]["global_rate_limit_enabled"] is False
        assert traffic["limits"]["application_concurrency_limit_enabled"] is False
        assert traffic["cache"]["resident_entries"] >= 0
        assert traffic["cache"]["resident_bytes"] >= 0
        assert traffic["cache"]["maximum_entries"] == 512
        assert traffic["cache"]["maximum_resident_bytes"] == 128 * 1024 * 1024
        assert "cache_resident_bytes" in traffic["definitions"]
        assert "cache_capacity" in traffic["definitions"]
        incremental = traffic["daily_incremental"]
        assert incremental["scope"] == "current_process_observations_not_live_readiness"
        assert incremental["source_snapshots"]["decodes"] >= 0
        assert incremental["source_snapshots"]["hits"] >= 0
        assert set(incremental["history_projections"]) == {"tw-day-trade", "tw-overnight"}
        assert str(server.repo_root) not in json.dumps(incremental)
        assert "daily_incremental" in traffic["definitions"]
        assert response.getheader("Server-Timing") is not None

        connection.request("GET", "/traffic/api/history?range=24h")
        response = connection.getresponse()
        assert response.status == 200
        history = json.loads(response.read())
        assert history["range"] == "24h"
        assert history["read_only"] is True
        assert history["coverage"]["observed_minutes"] == 1
        assert history["summary"]["requests"] >= 1
        assert len(history["trend"]) >= 90

        connection.request("GET", "/traffic/api/history?range=1y")
        response = connection.getresponse()
        assert response.status == 400
        assert json.loads(response.read()) == {"error": "invalid_request"}
    finally:
        connection.close()
        server.shutdown()
        thread.join(timeout=2)
        server.server_close()


def test_caddy_and_gateway_security_policy_stay_aligned() -> None:
    root = Path(__file__).resolve().parents[1]
    gateway = (root / "scripts/serve_public_dashboards.py").read_text(encoding="utf-8")
    caddy = (root / "deploy/caddy/Caddyfile.windows").read_text(encoding="utf-8")
    windows_supervisor = (root / "scripts/start_windows_public_caddy.ps1").read_text(
        encoding="utf-8"
    )
    launcher = (root / "scripts/run_public_dashboards.sh").read_text(encoding="utf-8")
    installer = (root / "scripts/install_public_dashboards_service.sh").read_text(
        encoding="utf-8"
    )
    unit = (root / "deploy/systemd/stockagent-public-dashboards.service.in").read_text(
        encoding="utf-8"
    )
    for token in (
        "Origin-Agent-Cluster",
        "X-Permitted-Cross-Domain-Policies",
        "script-src-attr 'none'",
        "style-src-attr 'none'",
        "frame-src 'none'",
    ):
        assert token in gateway
        assert token in caddy
    assert "max_header_size 16KB" in caddy
    assert "read_header 5s" in caddy
    assert "max_conns_per_host" not in caddy
    assert "health_uri /healthz" not in caddy
    assert '$gatewayHealthUri = "http://127.0.0.1:8770/healthz"' in windows_supervisor
    assert "Request-WslGateway \"backend_unhealthy\"" in windows_supervisor
    assert "@write_methods not method GET HEAD" in caddy
    assert 'header @write_methods Allow "GET, HEAD"' in caddy
    assert 'MALLOC_ARENA_MAX="${MALLOC_ARENA_MAX:-2}"' in launcher
    assert 'KMP_AFFINITY="${KMP_AFFINITY:-disabled}"' in launcher
    assert "export OMP_PROC_BIND=" not in launcher
    assert 'Environment="MALLOC_ARENA_MAX=2"' in unit
    assert "STOCKAGENT_DASHBOARD_PERFORMANCE_DIR" in unit
    assert "StateDirectory=stockagent-public-dashboards" in unit
    assert "StateDirectoryMode=0700" in unit
    assert "MemoryHigh=4G" in unit
    assert "MemoryMax=8G" in unit
    assert "MemorySwapMax=1G" in unit
    assert "TasksMax=4096" in unit
    assert "OOMScoreAdjust=-250" in unit
    assert "ExecStartPost=/usr/bin/bash \"__REPO_ROOT__/scripts/wait_public_dashboard_ready.sh\"" in unit
    readiness = (root / "scripts/wait_public_dashboard_ready.sh").read_text(
        encoding="utf-8"
    )
    unit_window = re.fullmatch(r"(\d+)s", dict(re.findall(r"^([A-Za-z]+)=(.*)$", unit, re.M))["TimeoutStartSec"])
    wait_window = re.search(r'\$\{STOCKAGENT_PUBLIC_DASHBOARD_READY_TIMEOUT_SECONDS:-(\d+)\}', readiness)
    request_window = re.search(r'--max-time (\d+)', readiness)
    retry_delay = re.search(r'^\s+sleep (\d+)\s*$', readiness, re.M)
    assert unit_window and wait_window and request_window and retry_delay
    # The last HTTP health probe and its sleep may straddle the internal
    # deadline. systemd must not kill the readiness check prematurely.
    assert int(unit_window[1]) > int(wait_window[1]) + int(request_window[1]) + int(retry_delay[1])
    assert 'STOCKAGENT_PUBLIC_DASHBOARD_PORT:-8770' in readiness
    assert '"http://127.0.0.1:${ready_port}/healthz"' in readiness
    assert "deadline=$((SECONDS + ready_seconds))" in readiness
    assert "systemctl restart stockagent-public-dashboards.service" in installer
    assert '"--no-restart"' in installer
    snapshot_unit = (
        root / "deploy/systemd/stockagent-data-refresh-status-snapshot.service.in"
    ).read_text(encoding="utf-8")
    assert "RestrictAddressFamilies=AF_UNIX" in snapshot_unit
    assert "ReadWritePaths=__REPO_ROOT__/artifacts/live/data_monitor" in snapshot_unit
    assert "AF_UNIX" not in unit
    assert "stockagent-data-refresh-status-snapshot.timer" in installer


def test_expired_cache_returns_stale_while_refreshing_in_background() -> None:
    server = _test_server()
    calls = 0
    refreshed = threading.Event()

    def builder() -> dict[str, int]:
        nonlocal calls
        calls += 1
        if calls == 2:
            refreshed.set()
        return {"value": calls}

    try:
        first = server.cached_local_json(
            cache_key="swr",
            ttl_seconds=0.05,
            cache_control="public, max-age=0",
            builder=builder,
        )
        time.sleep(0.06)
        stale = server.cached_local_json(
            cache_key="swr",
            ttl_seconds=0.05,
            cache_control="public, max-age=0",
            builder=builder,
        )
        assert json.loads(first.body) == {"value": 1}
        assert stale.body == first.body
        assert refreshed.wait(1.0)
        deadline = time.monotonic() + 1.0
        while json.loads(server._cache["swr"].response.body)["value"] != 2:
            assert time.monotonic() < deadline
            time.sleep(0.01)
    finally:
        server.server_close()


def test_new_history_revision_returns_verified_prior_body_while_rebuilding() -> None:
    server = _test_server()
    cache_prefix = "tw-history:all:::1m:"
    old_key = f"{cache_prefix}revision-1"
    new_key = f"{cache_prefix}revision-2"
    rebuilt = threading.Event()
    release_rebuild = threading.Event()
    try:
        first = server.cached_local_json(
            cache_key=old_key,
            ttl_seconds=55.0,
            stale_grace_seconds=60.0,
            cache_control="no-cache",
            builder=lambda: {"revision": 1},
        )

        def build_new_revision():
            rebuilt.set()
            assert release_rebuild.wait(1.0)
            return server.cached_local_json(
                cache_key=new_key,
                ttl_seconds=55.0,
                stale_grace_seconds=60.0,
                cache_control="no-cache",
                builder=lambda: {"revision": 2},
            )

        started = time.perf_counter()
        stale = server._revision_stale_or_build(
            cache_prefix=cache_prefix,
            cache_key=new_key,
            revision_token="revision-2",
            builder=build_new_revision,
        )
        assert (time.perf_counter() - started) < 0.1
        assert stale.body == first.body
        assert rebuilt.wait(0.5)
        release_rebuild.set()
        deadline = time.monotonic() + 1.0
        while new_key not in server._cache:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert json.loads(server._cache[new_key].response.body) == {"revision": 2}
    finally:
        release_rebuild.set()
        server.server_close()


def test_current_status_cache_does_not_serve_expired_freshness() -> None:
    server = _test_server()
    calls = 0

    def builder() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"value": calls}

    try:
        first = server.cached_local_json(
            cache_key="current",
            ttl_seconds=0.01,
            stale_grace_seconds=0,
            cache_control="no-store",
            builder=builder,
        )
        time.sleep(0.02)
        second = server.cached_local_json(
            cache_key="current",
            ttl_seconds=0.01,
            stale_grace_seconds=0,
            cache_control="no-store",
            builder=builder,
        )
        assert json.loads(first.body) == {"value": 1}
        assert json.loads(second.body) == {"value": 2}
    finally:
        server.server_close()


def test_unrelated_cache_keys_do_not_block_each_other() -> None:
    server = _test_server()
    slow_started = threading.Event()
    release_slow = threading.Event()
    fast_done = threading.Event()

    def slow_builder() -> dict[str, bool]:
        slow_started.set()
        assert release_slow.wait(1.0)
        return {"slow": True}

    def call_slow() -> None:
        server.cached_local_json(
            cache_key="slow",
            ttl_seconds=1,
            cache_control="no-store",
            builder=slow_builder,
        )

    def call_fast() -> None:
        server.cached_local_json(
            cache_key="fast",
            ttl_seconds=1,
            cache_control="no-store",
            builder=lambda: {"fast": True},
        )
        fast_done.set()

    slow_thread = threading.Thread(target=call_slow)
    fast_thread = threading.Thread(target=call_fast)
    try:
        slow_thread.start()
        assert slow_started.wait(0.5)
        fast_thread.start()
        assert fast_done.wait(0.5)
    finally:
        release_slow.set()
        slow_thread.join(timeout=1)
        fast_thread.join(timeout=1)
        server.server_close()


def test_same_cold_cache_key_is_built_once_under_concurrency() -> None:
    server = _test_server()
    calls = 0
    calls_lock = threading.Lock()
    responses: list[bytes] = []

    def builder() -> dict[str, int]:
        nonlocal calls
        with calls_lock:
            calls += 1
        time.sleep(0.05)
        return {"value": 1}

    def request() -> None:
        response = server.cached_local_json(
            cache_key="same-key",
            ttl_seconds=10.0,
            cache_control="no-store",
            builder=builder,
            stale_grace_seconds=0.0,
        )
        responses.append(response.body)

    workers = [threading.Thread(target=request) for _ in range(12)]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=2)
        assert all(not worker.is_alive() for worker in workers)
        assert calls == 1
        assert len(responses) == len(workers)
        assert all(json.loads(body) == {"value": 1} for body in responses)
    finally:
        server.server_close()


def test_response_cache_is_bounded_by_resident_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = _test_server()
    monkeypatch.setattr(
        "scripts.serve_public_dashboards.MAX_CACHE_BYTES",
        2_500,
    )
    try:
        for index in range(3):
            server.cached_local_json(
                cache_key=f"large-{index}",
                ttl_seconds=60.0,
                cache_control="no-store",
                builder=lambda index=index: {"payload": str(index) * 900},
            )
        residency = server.cache_residency()
        assert "large-2" in server._cache
        assert "large-0" not in server._cache
        assert residency["resident_entries"] == len(server._cache)
        assert residency["resident_bytes"] == sum(
            entry.response.resident_bytes for entry in server._cache.values()
        )
        assert residency["resident_bytes"] <= 2_500
        assert residency["maximum_resident_bytes"] == 2_500
    finally:
        server.server_close()


def test_single_oversized_response_does_not_defeat_cache_limit(monkeypatch):
    server = _test_server()
    monkeypatch.setattr("scripts.serve_public_dashboards.MAX_CACHE_BYTES", 100)
    try:
        response = server.cached_local_json(
            cache_key="oversized",
            ttl_seconds=60,
            cache_control="no-store",
            builder=lambda: {"payload": "x" * 1000},
        )
        assert len(json.loads(response.body)["payload"]) == 1000
        assert server.cache_residency()["resident_bytes"] <= 100
    finally:
        server.server_close()


def test_failed_unique_keys_do_not_leave_permanent_locks():
    server = _test_server()

    def fail():
        raise ValueError("fixture build failure")

    try:
        for index in range(50):
            with pytest.raises(ValueError, match="fixture build failure"):
                server.cached_local_json(
                    cache_key=f"failed-{index}",
                    ttl_seconds=60,
                    cache_control="no-store",
                    builder=fail,
                )
        assert not server._cache_key_locks
        assert not server._cache
    finally:
        server.server_close()


def test_lru_evicts_active_entry_without_replacing_waiters_lock(monkeypatch):
    server = _test_server()
    monkeypatch.setattr("scripts.serve_public_dashboards.MAX_CACHE_ENTRIES", 1)
    key_lock = threading.Lock()
    try:
        response = server.cached_local_json(
            cache_key="old",
            ttl_seconds=60,
            cache_control="no-store",
            builder=lambda: {},
        )
        with key_lock:
            server._cache_key_locks["old"] = key_lock
            server._store_cached_response("new", response, 60)
            assert server.cache_residency()["resident_entries"] == 1
            assert "old" not in server._cache
            assert server._cache_key_locks["old"] is key_lock
    finally:
        server.server_close()


@pytest.fixture
def protocol_server():
    server = _test_server()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = HTTPConnection("127.0.0.1", server.server_address[1], timeout=3)
    try:
        yield connection
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.mark.parametrize(
    "encoding", ["gzip;q=0", "notgzip", "gzip;q=0, *;q=1", "gzip;q=0.2, identity;q=1"]
)
def test_http_respects_unaccepted_or_less_preferred_gzip(protocol_server, encoding):
    protocol_server.request(
        "GET", "/dashboard-core.js", headers={"Accept-Encoding": encoding}
    )
    response = protocol_server.getresponse()
    body = response.read()
    assert response.status == 200
    assert response.getheader("Content-Encoding") is None
    assert response.getheader("Vary") == "Accept-Encoding"
    assert b"StockAgentDashboard" in body


@pytest.mark.parametrize('route,marker',[
    ('/feature-page-constraints.js',b'StockAgentFeaturePageConstraints'),
    ('/feature-page-contract.js',b'validateFeaturePage'),
])
def test_feature_page_shared_contract_is_served_by_the_actual_gateway(protocol_server,route,marker):
    protocol_server.request('GET',route,headers={'Accept-Encoding':'identity'})
    response=protocol_server.getresponse();body=response.read()
    assert response.status==200
    assert response.getheader('Content-Type')=='text/javascript; charset=utf-8'
    assert marker in body
    assert b'CONTROL_PLANE_DSN' not in body


def test_encoding_variants_have_distinct_validators_and_valid_304(protocol_server):
    tags = {}
    for encoding in ("identity", "gzip"):
        protocol_server.request(
            "GET", "/dashboard-core.js", headers={"Accept-Encoding": encoding}
        )
        response = protocol_server.getresponse()
        response.read()
        assert response.status == 200
        tags[encoding] = response.getheader("ETag")
    assert tags["identity"] != tags["gzip"]
    protocol_server.request(
        "GET",
        "/dashboard-core.js",
        headers={
            "Accept-Encoding": "gzip",
            "If-None-Match": f'"different", W/{tags["gzip"]}',
        },
    )
    response = protocol_server.getresponse()
    assert response.read() == b""
    assert response.status == 304
    assert response.getheader("Vary") == "Accept-Encoding"
    assert response.getheader("Content-Length") is None


def test_server_timing_is_request_local_on_same_keepalive_connection(protocol_server):
    timings = []
    for _ in range(2):
        protocol_server.request("GET", "/dashboard-core.js")
        response = protocol_server.getresponse()
        response.read()
        timings.append(response.getheader("Server-Timing"))
    assert 'cache;desc="static_build"' in timings[0]
    assert 'cache;desc="static_hit"' in timings[1]
    for timing in timings:
        assert re.search(r"app;dur=[\d.]+", timing)
        assert "cache_wait;dur=" in timing
        assert "build;dur=" in timing
        assert "/root/" not in timing
    protocol_server.request("GET", "/not-a-route")
    response = protocol_server.getresponse()
    response.read()
    assert "cache;desc=" not in response.getheader("Server-Timing")


def test_static_cache_detects_same_size_restored_mtime(tmp_path):
    import os

    server = _test_server()
    try:
        path = tmp_path / "asset.js"
        path.write_bytes(b"old")
        before = path.stat()

        def read():
            return server.cached_static(
                path, content_type="text/javascript", cache_control="no-store"
            )

        first = read()
        path.write_bytes(b"new")
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        second = read()
        assert first.body == b"old"
        assert second.body == b"new"
        assert first.etag != second.etag
    finally:
        server.server_close()


def test_http_rejects_when_all_supported_encodings_are_forbidden(protocol_server):
    protocol_server.request(
        "GET",
        "/dashboard-core.js",
        headers={"Accept-Encoding": "identity;q=0, gzip;q=0"},
    )
    response = protocol_server.getresponse()
    response.read()
    assert response.status == 406


def test_rejected_post_body_cannot_be_parsed_as_next_request(protocol_server):
    protocol_server.request("POST", "/", body=b"unconsumed request payload")
    response = protocol_server.getresponse()
    response.read()
    assert response.status == 405
    assert response.getheader("Connection") == "close"


@pytest.mark.parametrize("method", ["GET", "HEAD"])
def test_read_only_request_body_is_rejected_and_connection_closed(
    protocol_server, method
):
    protocol_server.request(method, "/healthz", body=b"unexpected body")
    response = protocol_server.getresponse()
    body = response.read()
    assert response.status == 400
    assert response.getheader("Connection") == "close"
    if method == "GET":
        assert json.loads(body) == {"error": "request_body_not_supported"}
    else:
        assert body == b""


def test_read_only_chunked_request_is_rejected_without_reading_body(protocol_server):
    protocol_server.request("GET", "/healthz", headers={"Transfer-Encoding": "chunked"})
    response = protocol_server.getresponse()
    assert response.status == 400
    assert response.getheader("Connection") == "close"
    response.read()


@pytest.mark.parametrize(
    "path",
    [
        "/api/overview",
        "/taifex/api/status",
        "/finmind/api/status",
        "/data-monitor/api/status",
        "/traffic/api/status",
    ],
)
def test_parameterless_public_routes_reject_unknown_query(protocol_server, path):
    protocol_server.request("GET", path + "?unexpected=fixture")
    response = protocol_server.getresponse()
    assert response.status == 400
    assert json.loads(response.read()) == {"error": "invalid_request"}


def test_malformed_request_target_returns_sanitized_400(protocol_server):
    protocol_server.putrequest("GET", "http://[", skip_host=True)
    protocol_server.putheader("Host", "localhost")
    protocol_server.endheaders()
    response = protocol_server.getresponse()
    assert response.status == 400
    assert json.loads(response.read()) == {"error": "invalid_request"}


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (None, "identity"),
        ("", "identity"),
        ("*", "gzip"),
        ("*;q=0", None),
        ("gzip;q=0, *;q=1", "identity"),
        ("gzip;q=0.5, identity;q=0", "gzip"),
        ("gzip;q=0;q=1", "identity"),
        ("gzip;q=NaN", "identity"),
        ("gzip;q=1.1", "identity"),
        ("gzip;q=0.8, identity;q=0.9", "identity"),
    ],
)
def test_encoding_quality_contract(header, expected):
    from scripts.serve_public_dashboards import _preferred_encoding

    assert _preferred_encoding(header, gzip_available=True) == expected


def test_overview_cache_matches_one_minute_client_refresh_contract() -> None:
    source = (
        Path(__file__).resolve().parents[1] / "scripts/serve_public_dashboards.py"
    ).read_text(encoding="utf-8")
    assert 'cache_key="public-overview"' in source
    assert "ttl_seconds=55.0" in source
    assert "ThreadPoolExecutor" in source


def test_startup_listens_for_every_audience_without_unrequested_history(monkeypatch):
    from scripts import serve_public_dashboards as gateway

    listen, workers = [], []

    class Listener:
        def __init__(self, address, *, audience="public", traffic_observer=None, **_):
            self.audience, self.traffic_observer = audience, traffic_observer or object()

        def serve_forever(self, **_):
            listen.append(self.audience)

        def shutdown(self):
            pass

        def server_close(self):
            pass

    def launch(*, target, name, daemon):
        workers.append(name)
        return type("Worker", (), {"start": staticmethod(target)})()

    monkeypatch.setattr(gateway, "PublicDashboardServer", Listener)
    monkeypatch.setattr(gateway.threading, "Thread", launch)
    assert gateway.main(["--owner-port", "8771", "--member-port", "8772"]) == 0
    assert listen == ["owner", "member", "public"]
    assert workers == ["owner-dashboard-listener", "member-dashboard-listener"]


def test_token_bucket_rate_limiter_refills_and_caps_client_table() -> None:
    limiter = TokenBucketRateLimiter(
        capacity=2.0, refill_per_second=1.0, maximum_clients=2
    )
    assert limiter.allow("a", now=0.0)
    assert limiter.allow("a", now=0.0)
    assert not limiter.allow("a", now=0.0)
    assert limiter.allow("a", now=1.0)
    assert limiter.allow("b", now=1.0)
    assert limiter.allow("c", now=1.0)
    assert len(limiter._buckets) == 2


def test_public_traffic_observer_is_bounded_anonymous_and_reconcilable() -> None:
    observer = PublicTrafficObserver()
    for path, status, latency_ms, size in (
        ("/", 200, 0.4, 100),
        ("/traffic/api/status", 200, 3.0, 200),
        ("/arbitrary/private-looking/path", 404, 17.0, 30),
    ):
        observed = observer.request_started(path)
        observer.request_finished(
            observed=observed,
            path=path,
            status=status,
            latency_ms=latency_ms,
            response_body_bytes=size,
        )
    observer.record_cache("static_build")
    observer.record_cache("static_hit")

    snapshot = observer.snapshot()
    minute = snapshot["windows"]["1m"]
    assert minute["requests"] == 3
    assert minute["response_body_bytes"] == 330
    assert minute["latency_p50_ms"] <= minute["latency_p95_ms"]
    assert minute["latency_p95_ms"] <= minute["latency_p99_ms"]
    assert minute["latency_p99_ms"] <= minute["latency_max_ms"]
    assert sum(row["requests"] for row in snapshot["routes"]) == 3
    assert {row["route"] for row in snapshot["routes"]} == {
        "/",
        "/traffic/api/status",
        "其他／未命中",
    }
    assert snapshot["cache"]["hit_ratio"] == 0.5
    encoded = json.dumps(snapshot, ensure_ascii=False).lower()
    assert "user_agent" not in _keys(snapshot)
    assert "user-agent" in snapshot["definitions"]["visitor"].lower()
    assert "127.0.0.1" not in encoded
    assert "private-looking" not in encoded


def test_public_traffic_history_persists_phases_and_survives_restart(
    tmp_path: Path,
) -> None:
    observer = PublicTrafficObserver(history_root=tmp_path)
    observed = observer.request_started("/tw-day-trade/api/status")
    observer.request_finished(
        observed=observed,
        path="/tw-day-trade/api/status",
        status=200,
        latency_ms=12.5,
        response_body_bytes=321,
        phase_durations_ms={
            "cache_wait": 0.5,
            "build": 8.0,
            "write": 1.0,
            "other": 3.0,
            "not_allowlisted": 99.0,
        },
    )
    observer.record_cache("build")

    live = observer.history_snapshot("24h")
    assert live["summary"]["requests"] == 1
    assert live["summary"]["response_body_bytes"] == 321
    assert live["coverage"]["observed_minutes"] == 1
    assert {row["phase"] for row in live["server_phases"]} == {
        "cache_wait",
        "build",
        "write",
        "other",
    }
    assert all(row["samples"] == 1 for row in live["server_phases"])
    assert live["routes"][0]["route"] == "/tw-day-trade/api/status"
    assert live["history_storage"]["health"] == "ready"
    observer.close()

    files = list(tmp_path.glob("*.jsonl"))
    assert len(files) == 1
    assert files[0].stat().st_mode & 0o777 == 0o600

    restarted = PublicTrafficObserver(history_root=tmp_path)
    try:
        persisted = restarted.history_snapshot("24h")
        assert persisted["summary"]["requests"] == 1
        assert persisted["history_storage"]["loaded_rows"] == 1
        assert persisted["coverage"]["process_segments"] >= 1
        assert persisted["cache"]["builds"] == 1
        request_buckets = [
            row for row in persisted["trend"] if row["requests"] == 1
        ]
        assert len(request_buckets) == 1
        assert request_buckets[0]["observed_minutes"] == 1
    finally:
        restarted.close()


def test_public_traffic_recent_readonly_view_preserves_copying_api(
    tmp_path: Path,
) -> None:
    minute = int(time.time()) // 60 * 60 - 60
    aggregate = TrafficAggregate()
    aggregate.record(
        latency_ms=4.0, response_body_bytes=50, status=200, route_kind="api"
    )
    store = PublicPerformanceHistoryStore(
        tmp_path,
        allowed_routes={"/traffic/api/status"},
        allowed_cache_outcomes={"fresh_hit"},
    )
    try:
        assert store.enqueue({
            "schema_version": 1,
            "minute_epoch": minute,
            "process_key": "0123456789abcdef",
            "aggregate": aggregate.to_payload(),
            "routes": {"/traffic/api/status": aggregate.to_payload()},
            "cache": {"fresh_hit": 1},
        })
        view = store.rows_since_readonly(minute)
        copied = store.rows_since(minute)
        assert view == copied
        assert view[0] is store._rows[0]
        assert copied[0] is not view[0]
        copied[0]["aggregate"]["requests"] = 99
        assert store.rows_since_readonly(minute)[0]["aggregate"]["requests"] == 1
    finally:
        store.close()


def test_public_performance_history_compacts_old_minutes_without_losing_counts(
    tmp_path: Path,
) -> None:
    old_hour = (int(time.time()) - 3 * 86_400) // 3_600 * 3_600
    aggregate = TrafficAggregate()
    aggregate.record(
        latency_ms=4.0,
        response_body_bytes=50,
        status=200,
        route_kind="api",
        phase_durations_ms={"build": 3.0, "other": 1.0},
    )
    store = PublicPerformanceHistoryStore(
        tmp_path,
        allowed_routes={"/traffic/api/status"},
        allowed_cache_outcomes={"fresh_hit"},
    )
    for offset in (0, 60):
        assert store.enqueue(
            {
                "schema_version": 1,
                "minute_epoch": old_hour + offset,
                "process_key": "0123456789abcdef",
                "aggregate": aggregate.to_payload(),
                "routes": {
                    "/traffic/api/status": aggregate.to_payload(),
                    "/private/query?token=secret": aggregate.to_payload(),
                },
                "cache": {"fresh_hit": 1, "secret-token": 99},
            }
        )
    assert store.status()["resident_rows"] == 0
    assert store.status()["resident_hour_rollups"] == 1
    rows = store.rows_since(old_hour)
    assert len(rows) == 1
    assert rows[0]["rollup_seconds"] == 3_600
    assert rows[0]["observed_minute_mask"].bit_count() == 2
    assert rows[0]["aggregate"]["requests"] == 2
    assert rows[0]["routes"].keys() == {"/traffic/api/status"}
    assert rows[0]["cache"] == {"fresh_hit": 2}
    store.close()

    restored = PublicPerformanceHistoryStore(
        tmp_path,
        allowed_routes={"/traffic/api/status"},
        allowed_cache_outcomes={"fresh_hit"},
    )
    try:
        rows = restored.rows_since(old_hour)
        assert len(rows) == 1
        assert rows[0]["aggregate"]["requests"] == 2
        assert restored.status()["loaded_rows"] == 2
    finally:
        restored.close()


def test_background_history_restore_is_nonblocking_and_merges_new_minutes_once(tmp_path, monkeypatch):
    minute = int(time.time()) // 60 * 60 - 60
    aggregate = TrafficAggregate()
    aggregate.record(latency_ms=4.0, response_body_bytes=50, status=200, route_kind="api")

    def row(epoch, key):
        return {"schema_version": 1, "minute_epoch": epoch, "process_key": key,
                "aggregate": aggregate.to_payload(), "routes": {}, "cache": {}}

    seed = PublicPerformanceHistoryStore(tmp_path)
    assert seed.enqueue(row(minute, "0123456789abcdef"))
    seed.close()
    started, release = threading.Event(), threading.Event()
    original = PublicPerformanceHistoryStore._restore_in_background

    def blocked_restore(self, sources):
        started.set()
        assert release.wait(10)
        original(self, sources)

    monkeypatch.setattr(PublicPerformanceHistoryStore, "_restore_in_background", blocked_restore)
    restored = PublicPerformanceHistoryStore(tmp_path, background_restore=True)
    try:
        assert started.wait(2)
        assert restored.status()["health"] == "warming"
        assert restored.status()["history_restore_in_progress"] is True
        assert restored.enqueue(row(minute, "fedcba9876543210"))
        old_minute = (minute - 3 * 86_400) // 3_600 * 3_600
        assert restored.enqueue(row(old_minute, "1111111111111111"))
        restored._queue.join()  # Both new rows are durable before the fenced prefix is read.
        assert len(restored.rows_since(minute)) == 1
        release.set()
        restored._restore_thread.join(timeout=10)
        assert not restored._restore_thread.is_alive()
        assert restored.status()["health"] == "ready"
        assert restored.status()["loaded_rows"] == 1
        rows = restored.rows_since(old_minute)
        assert sum(item["aggregate"]["requests"] for item in rows) == 3
    finally:
        release.set()
        restored.close()
    complete = PublicPerformanceHistoryStore(tmp_path)
    try:
        assert sum(item["aggregate"]["requests"] for item in complete.rows_since(old_minute)) == 3
    finally:
        complete.close()


def test_background_history_restore_reports_replaced_source_as_degraded(tmp_path, monkeypatch):
    minute = int(time.time()) // 60 * 60 - 60
    aggregate = TrafficAggregate()
    aggregate.record(latency_ms=4.0, response_body_bytes=50, status=200, route_kind="api")
    seed = PublicPerformanceHistoryStore(tmp_path)
    assert seed.enqueue({"schema_version": 1, "minute_epoch": minute, "process_key": "0123456789abcdef",
                         "aggregate": aggregate.to_payload(), "routes": {}, "cache": {}})
    seed.close()
    source = next(tmp_path.glob("*.jsonl"))
    started, release = threading.Event(), threading.Event()
    original = PublicPerformanceHistoryStore._restore_in_background

    def blocked_restore(self, sources):
        started.set()
        assert release.wait(10)
        original(self, sources)

    monkeypatch.setattr(PublicPerformanceHistoryStore, "_restore_in_background", blocked_restore)
    restored = PublicPerformanceHistoryStore(tmp_path, background_restore=True)
    try:
        assert started.wait(2)
        source.replace(tmp_path / "preserved-original")
        source.write_text("{}\n")
        release.set()
        restored._restore_thread.join(timeout=10)
        assert restored.status()["health"] == "degraded"
        assert restored.status()["loaded_rows"] == 0
        assert (tmp_path / "preserved-original").is_file()
    finally:
        release.set()
        restored.close()


def test_background_history_snapshot_never_reports_partial_swap_as_ready(tmp_path, monkeypatch):
    minute = int(time.time()) // 60 * 60 - 60
    aggregate = TrafficAggregate()
    aggregate.record(latency_ms=4.0, response_body_bytes=50, status=200, route_kind="api")
    seed = PublicPerformanceHistoryStore(tmp_path)
    assert seed.enqueue({"schema_version": 1, "minute_epoch": minute, "process_key": "0123456789abcdef",
                         "aggregate": aggregate.to_payload(), "routes": {}, "cache": {}})
    seed.close()
    started, release = threading.Event(), threading.Event()
    original_restore = PublicPerformanceHistoryStore._restore_in_background

    def blocked_restore(self, sources):
        started.set()
        assert release.wait(10)
        original_restore(self, sources)

    monkeypatch.setattr(PublicPerformanceHistoryStore, "_restore_in_background", blocked_restore)
    observer = PublicTrafficObserver(history_root=tmp_path, background_history_restore=True)
    try:
        assert started.wait(2)
        store = observer._history_store
        original_rows = store.rows_since_readonly

        def rows_before_atomic_swap(since):
            rows = original_rows(since)
            release.set()
            store._restore_thread.join(timeout=10)
            assert not store._restore_thread.is_alive()
            return rows

        monkeypatch.setattr(store, "rows_since_readonly", rows_before_atomic_swap)
        partial = observer.history_snapshot("24h")
        assert partial["summary"]["requests"] == 0
        assert partial["history_storage"]["health"] == "warming"
        assert partial["history_storage"]["history_restore_in_progress"] is True
        assert store.status()["health"] == "ready"
        monkeypatch.setattr(store, "rows_since_readonly", original_rows)
        complete = observer.history_snapshot("24h")
        assert complete["summary"]["requests"] == 1
        assert complete["history_storage"]["health"] == "ready"
        assert complete["history_storage"]["history_restore_in_progress"] is False
    finally:
        release.set()
        observer.close()


def test_background_history_thread_start_failure_keeps_writer_available(tmp_path, monkeypatch):
    original = threading.Thread.start

    def start(thread):
        if thread.name == "public-performance-history-restore":
            raise RuntimeError("thread unavailable")
        return original(thread)

    monkeypatch.setattr(threading.Thread, "start", start)
    store = PublicPerformanceHistoryStore(tmp_path, background_restore=True)
    try:
        assert store.status()["health"] == "degraded"
        assert store.status()["enabled"] is True
        assert store.status()["history_restore_in_progress"] is False
        aggregate = TrafficAggregate()
        aggregate.record(latency_ms=4.0, response_body_bytes=50, status=200, route_kind="api")
        assert store.enqueue({"schema_version": 1, "minute_epoch": int(time.time()) // 60 * 60,
                              "process_key": "0123456789abcdef", "aggregate": aggregate.to_payload(),
                              "routes": {}, "cache": {}})
        store._queue.join()
        assert len(list(tmp_path.glob("*.jsonl"))) == 1
    finally:
        store.close()


def test_background_history_keeps_the_existing_unicode_line_limit(tmp_path):
    minute = int(time.time()) // 60 * 60 - 60
    aggregate = TrafficAggregate()
    aggregate.record(latency_ms=4.0, response_body_bytes=50, status=200, route_kind="api")
    row = {"schema_version": 1, "minute_epoch": minute, "process_key": "0123456789abcdef",
           "aggregate": aggregate.to_payload(), "routes": {}, "cache": {}, "unused": "測" * 400_000}
    day = datetime.fromtimestamp(minute, UTC).date().isoformat()
    (tmp_path / f"{day}.jsonl").write_text(json.dumps(row, ensure_ascii=False) + "\n")
    restored = PublicPerformanceHistoryStore(tmp_path, background_restore=True)
    try:
        restored._restore_thread.join(timeout=10)
        assert restored.status()["loaded_rows"] == 1
        assert restored.status()["invalid_rows"] == 0
        assert restored.status()["health"] == "ready"
    finally:
        restored.close()


def test_public_gateway_has_no_global_rate_or_fixed_concurrency_ceiling() -> None:
    root = Path(__file__).resolve().parents[1]
    source = (root / "scripts/serve_public_dashboards.py").read_text(encoding="utf-8")
    caddy = (root / "deploy/caddy/Caddyfile.windows").read_text(encoding="utf-8")
    assert "HTTPStatus.TOO_MANY_REQUESTS" not in source
    assert "global_api_limiter" not in source
    assert "api_slots" not in source
    assert "max_conns_per_host" not in caddy

    server = _test_server()
    original_cached_static = server.cached_static
    all_requests_entered = threading.Barrier(48)

    def delayed_cached_static(*args: object, **kwargs: object):
        all_requests_entered.wait(timeout=5)
        return original_cached_static(*args, **kwargs)

    server.cached_static = delayed_cached_static  # type: ignore[method-assign]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    statuses: list[int] = []
    lock = threading.Lock()

    def request_static() -> None:
        connection = HTTPConnection("127.0.0.1", server.server_address[1], timeout=5)
        try:
            connection.request("GET", "/traffic/app.js")
            response = connection.getresponse()
            response.read()
            with lock:
                statuses.append(response.status)
        finally:
            connection.close()

    workers = [threading.Thread(target=request_static) for _ in range(48)]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=8)
        assert all(not worker.is_alive() for worker in workers)
        assert statuses == [200] * 48
        assert server.traffic_observer.snapshot()["connections"]["peak_in_flight"] > 32
    finally:
        server.shutdown()
        thread.join(timeout=2)
        server.server_close()


def test_public_route_and_request_errors_are_distinct_from_internal_failures() -> None:
    with pytest.raises(InvalidPublicRequest):
        PublicDashboardHandler._signal_query("limit=not-a-number")
    with pytest.raises(InvalidPublicRequest):
        PublicDashboardHandler._history_range_query("range=unsupported")
    assert issubclass(PublicRouteNotFound, KeyError)


def test_tw_browser_shares_validated_fallback_when_full_status_is_unavailable() -> None:
    """The two lightweight views must reach the lower tables without invented fills."""
    playwright = pytest.importorskip("playwright.sync_api")
    from urllib.parse import urlsplit
    from scripts.probe_browser_runtime import browser_profile_launch_options

    service_root = Path(__file__).resolve().parents[1] / "services"
    key = "a" * 32
    state = {
        "signals": {"schema_version": 1, "simulation_only": True, "production_order_possible": False,
                    "session_date": "2026-10-29", "modes": [{"market": "m", "label": "模型",
                    "status": "published", "signal_ready_at": "2026-10-29T09:00:01+08:00",
                    "revision_index": 1, "target_count": 101, "public_signal_key": key}],
                    "rows": [{"market": "m", "symbol": str(1000 + index), "name": "測試",
                              "target_weight": 0.1, "side": "long", "public_signal_key": key}
                             for index in range(101)]},
        "positions": {"schema_version": 1, "simulation_only": True, "production_order_possible": False,
                      "scope": "committed_open_positions_only", "state_revision": 7,
                      "as_of": "2026-10-29T10:45:00+08:00",
                      "modes": [{"market": "m", "label": "模型", "open_position_count": 1}],
                      "rows": [{"market": "m", "symbol": "1000", "session_date": "2026-10-29",
                                "side": "long", "status": "open", "signed_shares": 1000,
                                "target_weight": 0.1, "filled_shares": 1000}]},
    }
    baseline = json.loads(json.dumps(state))
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch(**browser_profile_launch_options("cpu-2d"))
        try:
            for width in (1366, 390):
                state = json.loads(json.dumps(baseline))
                page = browser.new_page(viewport={"width": width, "height": 800})
                errors: list[str] = []
                page.on("pageerror", lambda error: errors.append(str(error)))

                def serve(route) -> None:
                    path = urlsplit(route.request.url).path
                    if path == "/tw-day-trade/api/published-signals":
                        route.fulfill(status=200, json=state["signals"])
                    elif path == "/tw-day-trade/api/live-snapshot":
                        route.fulfill(status=200, json=state["positions"])
                    elif "/api/" in path:
                        route.fulfill(status=503, content_type="application/json", body='{"error":"unavailable"}')
                    else:
                        relative = ("tw_day_trade_dashboard/index.html" if path == "/tw-day-trade/"
                                    else "tw_day_trade_dashboard/" + path.removeprefix("/tw-day-trade/")
                                    if path.startswith("/tw-day-trade/") else "public_dashboards/" + path.lstrip("/"))
                        candidate = (service_root / relative).resolve()
                        if candidate.is_relative_to(service_root) and candidate.is_file():
                            route.fulfill(status=200, path=str(candidate))
                        else:
                            route.fulfill(status=404, body="not found")

                page.route("**/*", serve)
                page.goto("https://dashboard.test/tw-day-trade/", wait_until="domcontentloaded")
                page.locator("#signal-count").get_by_text("非完整交易紀錄").wait_for(timeout=10000)
                page.locator("#position-count").get_by_text("不含完整生命週期").wait_for(timeout=10000)
                assert page.locator("#signal-body tr").count() == 100
                assert "模擬委託及成交待核對" in page.locator("#signal-body").text_content()
                assert "0 股紙上成交" not in page.locator("#signal-body").text_content()
                page.locator("#load-more-signals").click()
                assert page.locator("#signal-body tr").count() == 101
                page.locator("#symbol-filter").fill("1000")
                assert page.locator("#signal-body tr").count() == 1
                assert page.locator("#position-body tr").count() == 1
                page.locator("#status-filter").select_option("closed")
                assert "無法套用" in page.locator("#signal-body").text_content()
                assert "無法查詢已平倉" in page.locator("#position-body").text_content()
                page.locator("#status-filter").select_option("all")
                page.locator("#symbol-filter").fill("")
                page.evaluate("window.fallbackTestMarker = {}")
                key2 = "b" * 32
                state["signals"]["modes"][0].update(revision_index=2, target_count=1, public_signal_key=key2)
                state["signals"]["rows"] = [{"market": "m", "symbol": "2317", "name": "新版本",
                                              "target_weight": -0.2, "side": "short", "public_signal_key": key2}]
                state["positions"].update(state_revision=8)
                state["positions"]["rows"][0].update(symbol="2317", signed_shares=-1000, side="short")
                page.locator("#force-refresh").click()
                page.locator("#signal-body").get_by_text("2317").wait_for(timeout=10000)
                page.locator("#position-body").get_by_text("2317").wait_for(timeout=10000)
                assert page.locator("#signal-body tr").count() == 1
                assert page.locator("#signal-body tr").get_attribute("data-public-signal-key") == key2
                assert page.evaluate("window.fallbackTestMarker != null && performance.getEntriesByType('navigation').length === 1")
                assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
                assert errors == []
                page.close()
        finally:
            browser.close()
