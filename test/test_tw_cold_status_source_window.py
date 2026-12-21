import json
from datetime import date
from stockagent.live import paper_journal as journal
from stockagent.live import tw_day_trade_dashboard as dash


def test_prior_diagnostic_date_is_cached_independently_and_never_reads_a_different_scope(tmp_path, monkeypatch):
    root = tmp_path / "paper"
    root.mkdir()
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    attempts = root / "opening_signal_latency.jsonl"
    attempts.write_bytes(b'{}\n')
    latency = root / "latency.jsonl"
    latency.write_bytes(b'{}\n')
    today, old = "2026-12-18", "2026-11-27"
    active = dash.dashboard_opening_diagnostics(root,today,["a","b"],publish_catalog=True)
    past = dash.dashboard_opening_diagnostics(root,old,["a","b"],publish_catalog=True,dated_slot=True)
    monkeypatch.setattr(dash,"dashboard_opening_attempt_rows",lambda *_: (_ for _ in ()).throw(AssertionError()))
    assert dash.dated_opening_diagnostics(root,old,["b","a"]) == past
    assert dash.dated_opening_diagnostics(root,today,["a","b"]) == active
    assert dash.dated_opening_diagnostics(root,today,["a"]) is None
    assert dash.dated_opening_diagnostics(root,"../test",["a","b"]) is None
    p=dash._event_catalog_path(root/"orders.jsonl").with_name(f"opening-diagnostics-{old}.v1")
    p.write_bytes(b"truncated")
    assert dash.dated_opening_diagnostics(root,old,["a","b"]) is None
    latency.write_bytes(b'[]\n')
    assert dash.dated_opening_diagnostics(root,today,["a","b"]) is None


def test_catalog_mode_shares_lease_and_excludes_all_replays(tmp_path, monkeypatch):
    import sys
    import pytest
    from scripts import maintain_tw_day_trade_minute_curves as owner
    visited=[]
    monkeypatch.setattr(owner,"_maintain_event_catalogs",
                        lambda *a: visited.append(a) or {"events":{"status":"published"}})
    monkeypatch.setattr(owner,"_completed_scope",lambda *_: pytest.fail("unexpected accounting"))
    path=tmp_path/"daily.json"
    monkeypatch.setattr(sys,"argv",["maintain","--catalog-only","--state-dir",str(tmp_path),"--status-path",str(path)])
    owner.main()
    assert len(visited)==1 and not path.exists() and path.with_suffix(".lock").is_file()
    sys.argv.append("--valuation-only-recovery")
    with pytest.raises(ValueError,match="catalog-only"):
        owner.main()
    assert len(visited)==1


def test_diagnostic_source_window_survives_missing_http_cache_but_not_source_or_roster_change(tmp_path,monkeypatch):
    root=tmp_path/"state"
    root.mkdir()
    day=date(2026,12,1).isoformat()
    opening=root/"opening_signal_latency.jsonl"
    latency=root/"latency.jsonl"
    opening.write_bytes(b'{}\ninvalid json\n')
    latency.write_bytes(b'{}\n')
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV,raising=False)
    expected=dash.dashboard_opening_diagnostics(root,day,["m"])
    assert expected[2]["integrity"]["malformed_lines"]==1
    assert dash.dashboard_opening_diagnostics(root,day,["m"],publish_catalog=True)==expected
    seen=[]
    original=dash.dashboard_opening_attempt_rows
    def observe(state):
        seen.append(state)
        return original(state)
    monkeypatch.setattr(dash,"dashboard_opening_attempt_rows",observe)
    assert dash.dashboard_opening_diagnostics(root,day,["m"])==expected and not seen
    assert dash.dashboard_opening_diagnostics(root,day,["other"])[1]==["other"] and len(seen)==1
    opening.write_bytes(b'{}\n{}\n')
    revised=dash.dashboard_opening_diagnostics(root,day,["m"])
    assert revised[2]["integrity"]["malformed_lines"]==0 and len(seen)==2
    assert dash.dashboard_opening_diagnostics(root,day,["m"],publish_catalog=True)==revised
    slot=dash._event_catalog_path(root/"orders.jsonl").with_name("opening-diagnostics.v1")
    slot.write_bytes(b"broken")
    assert dash.dashboard_opening_diagnostics(root,day,["m"])==revised and len(seen)==3
    latency.unlink()
    assert dash.dashboard_opening_diagnostics(root,day,["m"],publish_catalog=True) is None


def test_status_span_catalog_never_aliases_date_policies(tmp_path,monkeypatch):
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV,raising=False)
    root=tmp_path/"paper"
    root.mkdir()
    source=root/"marks.jsonl"
    source.write_text(json.dumps({"recorded_at":"2026-11-30T16:03:22+00:00"})+"\n")
    journal.publish_snapshot(source,operation="seed")
    dash.maintain_event_session_index(source)
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    assert sorted(dash._ledger_session_index(source,recorded_at_fallback=True).spans)==["2026-12-01"]
    assert dash._event_catalog_seed(source,stat=source.stat(),recorded_at_fallback=False) is None
    assert not dash._ledger_session_index(source,recorded_at_fallback=False).spans


def test_latency_summary_index_reads_new_dates_without_mixing_sources(tmp_path, monkeypatch):
    monkeypatch.delenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    source = tmp_path / "latency.jsonl"
    first = {"recorded_at": "2026-11-30T16:03:22+00:00", "latency_ms": 80}
    second = {"recorded_at": "2026-12-01T16:03:22+00:00", "latency_ms": 23}
    source.write_text(json.dumps(first) + "\n")
    receipt = dash.maintain_event_session_index(source)
    assert receipt["verification"] == "raw_prefix_sha256"
    with source.open("a") as stream:
        stream.write(json.dumps(second) + "\n")
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    for day, expected in [("2026-12-01", [first]), ("2026-12-02", [second]), ("2026-11-30", [])]:
        assert dash._tail_for_session(source, 5, day, recorded_at_fallback=True) == expected
    assert not dash._ledger_session_index(source, recorded_at_fallback=False).spans


def test_summary_projection_preserves_inventory_and_non_execution_evidence(tmp_path):
    day = "2026-11-27"
    position = dict(position_id="a", market="m", session_date=day, signed_shares=-1000,
                    requested_shares=2000, filled_shares=1000, name="detail only")
    closed = dict(position, position_id="b", signed_shares=0, nontrade_settlement=dict(
        contract="last_observed_trade_nonexecution_book_settlement_v1", quantity=1000,
        broker_fill=False, exchange_fill=False, simulated_fill=False))
    folder = tmp_path / "position_history" / day
    folder.mkdir(parents=True)
    (folder / "m.json").write_text(json.dumps(dict(session_date=day, positions=[position, closed])))
    brief = dash._historical_positions(tmp_path, day, summary_only=True)
    full = dash._historical_positions(tmp_path, day)
    assert "name" not in brief[0] and full[0]["name"] == "detail only"
    for a, b in zip(brief, full, strict=True):
        for key in ("position_id", "market", "session_date", "signed_shares", "requested_shares",
                    "filled_shares", "nontrade_settlement_contract", "nontrade_settlement_shares"):
            assert a.get(key) == b.get(key)
    assert brief[1]["nontrade_settlement_shares"] == 1000


def test_summary_cold_count_is_pending_until_exact_and_never_scans(tmp_path, monkeypatch):
    path = tmp_path / "signals.jsonl"
    path.write_text("{}\n{}\n")
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, str(tmp_path))
    monkeypatch.setattr(dash, "_SIGNAL_LINE_COUNT_SYNC_MAX_BYTES", 1)
    with monkeypatch.context() as c:
        def no_scan(*args, **kwargs):
            raise AssertionError("status request initiated a full count")
        c.setattr(dash, "open_paper_journal_from_parent", no_scan)
        assert dash._summary_line_count(path) is None
    assert dash._line_count(path) == 2
    dash._LINE_COUNT_CACHE.pop(path.resolve(), None)
    assert dash._summary_line_count(path) == 2
    with path.open("a") as fp:
        fp.write("{}\n")
    assert dash._summary_line_count(path) is None
    assert dash._line_count(path) == dash._summary_line_count(path) == 3


def test_summary_does_not_wait_on_an_active_count(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    path = tmp_path / "signals.jsonl"
    path.write_text("{}\n")
    monkeypatch.setattr(dash, "_SIGNAL_LINE_COUNT_SYNC_MAX_BYTES", 1)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with dash._shared_query_lock(("ledger_line_count", path.resolve())):
            assert pool.submit(dash._summary_line_count, path).result(timeout=2) is None


def test_warm_count_reuses_raw_day_rows_not_locators_or_overnight(tmp_path, monkeypatch):
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    observed = []
    original = dash._object
    def track(path, **kwargs):
        observed.append(path)
        return original(path, **kwargs)
    monkeypatch.setattr(dash, "_object", track)
    day = "2026-11-27"
    def write(directory, name, positions):
        folder = tmp_path / directory / day
        folder.mkdir(exist_ok=True, parents=True)
        path = folder / f"{name}.json"
        path.write_text(json.dumps(dict(session_date=day, positions=positions)))
        return path
    row = dict(position_id="duplicate", signed_shares=1000)
    first = write("position_history", "m", [row, row, None])
    write("position_history", "empty", [])
    write(dash.OVERNIGHT_POSITION_HISTORY_DIRNAME, "n", [dict(position_id="o")])
    index = dash._position_history_index(tmp_path)
    assert len(index.entries) == 2 and len(observed) == 3
    observed.clear()
    assert dash._historical_position_count(tmp_path) == 3
    dash._POSITION_HISTORY_INDEX_CACHE.pop(tmp_path.resolve())
    assert dash._historical_position_count(tmp_path) == 3 and not observed
    write("position_history", "m", [row])
    assert dash._historical_position_count(tmp_path) == 1 and observed == [first]
