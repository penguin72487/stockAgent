"""Cold latest-session projections retain complete source/identity evidence."""
from copy import deepcopy
import hashlib
import json

import pytest

from stockagent.live import tw_day_trade_dashboard as dashboard


@pytest.fixture
def latest_case(tmp_path, monkeypatch):
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    day = "2026-11-13"
    rows = [{"session_date": day, "market": "m", "symbol": symbol, "signal_id": "original",
             "target_weight": weight, "status": "waiting_price", "reason": "missing_open_price"}
            for symbol, weight in [("2330", .3), ("0050", -.2)]]
    source = tmp_path / "signals.jsonl"
    source.write_text("".join(json.dumps(row) + "\n" for row in rows))
    state = {"enabled_markets": ["m"], "modes": {"m": {
        "session_date": day, "signal_id": "original", "target_symbol_count": 2}}}
    kwargs = dict(day=day, mode="all", maximum_scan_rows=100, _narrow_projection=True)
    return tmp_path, source, state, kwargs, rows


def test_source_cold_build_and_process_cold_read_model_are_distinct(latest_case, monkeypatch):
    root, source, state, kwargs, expected = latest_case
    assert dashboard._latest_committed_signal_rows(root, state, **kwargs) == expected
    files = list((root / "cache").rglob("bounded-latest-committed-v1/*.jsonl"))
    assert len(files) == 1
    monkeypatch.setattr(dashboard, "open_paper_journal", lambda *a, **kw: pytest.fail("no wide-source reparse on exact read model"))
    assert dashboard._latest_committed_signal_rows(root, deepcopy(state), **kwargs) == expected
    source.write_text(source.read_text().replace('0.3', '0.4'))
    with pytest.raises(BaseException, match="no wide-source reparse"):
        dashboard._latest_committed_signal_rows(root, state, **kwargs)


@pytest.mark.parametrize("damage", ["checksum", "truncated", "duplicate", "signal", "day", "unknown_field", "generation", "schema"])
def test_invalid_derived_cache_never_hides_source_or_drops_rows(latest_case, damage):
    root, _source, state, kwargs, expected = latest_case
    assert dashboard._latest_committed_signal_rows(root, state, **kwargs) == expected
    path = next((root / "cache").rglob("bounded-latest-committed-v1/*.jsonl"))
    header, _, body = path.read_bytes().partition(b"\n")
    receipt, rows = json.loads(header), json.loads(body)
    if damage == "checksum":
        receipt["body_sha256"] = "bad"
    elif damage == "truncated":
        rows.pop()
    elif damage == "duplicate":
        rows[1] = deepcopy(rows[0])
    elif damage == "signal":
        rows[0]["signal_id"] = "not-current"
    elif damage == "day":
        rows[0]["session_date"] = "2026-11-12"
    elif damage == "unknown_field":
        rows[0]["fake_execution"] = True
    elif damage == "generation":
        receipt["source_generation"][2] += 1
    elif damage == "schema":
        receipt["schema"] = "different-ABI"
    body = json.dumps(rows).encode()
    if damage != "checksum":
        receipt["body_sha256"] = hashlib.sha256(body).hexdigest()
    path.write_bytes(json.dumps(receipt).encode() + b"\n" + body)
    assert dashboard._latest_committed_signal_rows(root, state, **kwargs) == expected


def test_incomplete_latest_source_is_not_a_published_read_model(latest_case):
    root, _source, state, kwargs, _expected = latest_case
    state["modes"]["m"]["target_symbol_count"] += 1
    assert dashboard._latest_committed_signal_rows(root, state, **kwargs) is None
    assert not list((root / "cache").rglob("bounded-latest-committed-v1/*.jsonl"))


def test_projection_scope_tracks_signal_and_mode_membership(latest_case):
    root, _source, state, kwargs, expected = latest_case
    assert dashboard._latest_committed_signal_rows(root, state, **kwargs) == expected
    state["modes"]["m"]["signal_id"] = "new-revision-without-rows"
    assert dashboard._latest_committed_signal_rows(root, state, **kwargs) is None


def test_scoped_lifecycle_overlays_equal_complete_projection_for_page_only():
    day = "2026-11-13"
    mode = {"session_date": day, "market": "m", "signal_id": "revision-2",
        "day_trade_signal_update_policy": "progressive_open_reference_rebalance_v1",
        "positions": {}, "signal_inventory_targets": {str(n): n * 1000 for n in range(2000)},
        "signal_reductions": {"3": {"requested_shares": 2000, "filled_shares": 1000}},
        "opening_signal_revision": {"index": 2}}
    state = {"modes": {"m": mode}}
    full, _ = dashboard._signal_position_overlays(state)
    rows = [{"market": "m", "symbol": str(n), "session_date": day, "signal_id": "revision-2"}
            for n in (0, 3, 500)]
    page, signature = dashboard._signal_position_overlays(state, rows=rows)
    assert len(page) == 3
    assert page == {key: value for key, value in full.items() if key[2] in {"0", "3", "500"}}
    mode["signal_inventory_targets"]["1000"] += 1000
    assert dashboard._signal_position_overlays(state, rows=rows)[1] == signature
    mode["signal_inventory_targets"]["3"] += 1000
    assert dashboard._signal_position_overlays(state, rows=rows)[1] != signature


@pytest.mark.parametrize("rewrite", [False, True])
def test_process_cold_read_model_pins_source_bytes_across_later_append(tmp_path, monkeypatch, rewrite):
    from stockagent.live import tw_day_trade_service_sync as sync
    from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
    from test_tw_day_trade_simulation import _spec, _now

    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    engine = TwDayTradeSimulationEngine(tmp_path / "ledger")
    spec = _spec(tmp_path)
    engine.update_readiness([spec], now=_now(8, 59))
    day = "2026-10-06"
    engine.state["modes"][spec.market].update(session_date=day, signal_id="committed", target_symbol_count=2)
    rows = [{"market": spec.market, "session_date": day, "signal_id": "committed", "symbol": s}
            for s in ("2330", "2317")]
    path = engine.signals_path
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    engine._persist(_now(8, 59))
    options = dict(day=day, mode="all", maximum_scan_rows=100, _narrow_projection=True)
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json", "status.json"), journal_names=("signals.jsonl",)):
        assert dashboard._latest_committed_signal_rows(engine.state_dir, engine.state, **options) == rows
    monkeypatch.setattr(sync, "_signal_tail_cache_candidates", lambda _context: [])
    monkeypatch.setattr(dashboard, "_decode_committed_signal_batch", lambda *a: pytest.fail("read model must not reparse source JSON"))
    from contextlib import nullcontext
    with (pytest.raises(sync.PaperReadChanged) if rewrite else nullcontext()):
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json", "status.json"), journal_names=("signals.jsonl",)):
            assert dashboard._latest_committed_signal_rows(engine.state_dir, engine.state, **options) == rows
            assert sync._CAPTURED_PAPER_TAILS.get()["copies"]["signals.jsonl"]["accepted"]
            with path.open("ab") as stream:
                stream.write(b'{"signal_id":"later-uncommitted"}\n')
            if rewrite:
                with path.open("r+b") as stream:
                    stream.write(b'{"symbol":"9999"')
