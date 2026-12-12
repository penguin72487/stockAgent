"""As-of detail views permit newer commits, never changed consumed journals."""
import json
import os
import threading
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path

import pytest

from stockagent.live import tw_day_trade_dashboard as dashboard
from stockagent.live import tw_day_trade_service_sync as sync
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine
from test_tw_day_trade_simulation import _spec, _now


@pytest.fixture
def engine(tmp_path):
    value = TwDayTradeSimulationEngine(tmp_path / "repo/artifacts/live/tw_day_trade_simulation")
    value._test_spec = _spec(tmp_path)
    value.update_readiness([value._test_spec], now=_now(8, 59))
    return value


@pytest.mark.parametrize("changed", [None, "marks.jsonl", "fills.jsonl"])
def test_minute_gap_census_tolerates_heartbeat_but_fences_ledger(engine, monkeypatch, changed):
    from scripts.prepare_tw_day_trade_recovery_batch import read_minute_gap_census

    def slow_read(*args):
        engine.update_readiness([engine._test_spec], now=_now(8, 59, 1))
        if changed:
            with (engine.state_dir / changed).open("a") as journal:
                journal.write("{}\n")
        return []

    monkeypatch.setattr(dashboard, "_tail_for_session", slow_read)
    def census():
        return read_minute_gap_census(engine.state_dir, day=_now(8, 59).date(), markets={"a"})
    if changed:
        with pytest.raises(sync.PaperReadChanged):
            census()
    else:
        assert len(census()["modes"]["a"]["missing_clocks"]) == 270


@pytest.mark.parametrize("damage", [None, "rewrite", "truncate", "replace", "unaccepted", "reread"])
def test_copied_committed_journal_tail_is_stable_but_never_a_whole_prefix_bypass(engine, damage):
    from stockagent.live.paper_journal import open_paper_journal
    path = engine.state_dir / "signals.jsonl"
    original = b'{"symbol":"2330","weight":0.1}\n'
    path.write_bytes(original)
    engine._persist(_now(8,59))
    before = path.stat()
    if damage in {"rewrite","truncate","replace","unaccepted","reread"}:
        expected = pytest.raises(sync.PaperReadChanged)
    else:
        from contextlib import nullcontext
        expected = nullcontext()
    with expected:
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json","status.json"), journal_names=("signals.jsonl",)):
            copy = sync.capture_committed_journal_tail(path,maximum_bytes=1024)
            assert copy["data"] == original
            if damage != "unaccepted": sync.accept_committed_journal_tail(path,copy)
            with path.open("ab") as stream: stream.write(b'{"symbol":"2317","weight":0.2}\n')
            if damage == "rewrite":
                with path.open("r+b") as stream: stream.write(b'{"symbol":"9999"')
            if damage == "truncate": path.write_bytes(b'')
            if damage == "replace":
                other=path.with_suffix('.replaced');other.write_bytes(path.read_bytes());other.replace(path)
            if damage == "reread":
                with open_paper_journal(path,"rb") as stream: assert stream.read()
            if damage is None:
                assert sync.captured_paper_source_stat(path).st_size == before.st_size
                assert path.stat().st_size > before.st_size
    assert sync._CAPTURED_PAPER_TAILS.get() is None


def test_latest_decisions_are_copied_before_decode_and_keep_exact_committed_ids(engine,monkeypatch):
    path=engine.state_dir/'signals.jsonl'
    market=engine._test_spec.market
    mode=engine.state['modes'][market]
    mode.update(session_date='2026-10-06',signal_id='committed',target_symbol_count=2)
    rows=[{'market':market,'session_date':'2026-10-06','signal_id':'committed','symbol':symbol}
          for symbol in ('2330','2317')]
    path.write_text(''.join(json.dumps(row)+'\n' for row in rows))
    engine._persist(_now(8,59))
    original=json.loads
    appended=[]
    def decode(value,*args,**kwargs):
        if not appended and isinstance(value,bytes) and b'"signal_id": "committed"' in value:
            appended.append(True)
            with path.open('ab') as stream:
                stream.write((json.dumps({**rows[0],'signal_id':'uncommitted-new'})+'\n').encode())
        return original(value,*args,**kwargs)
    monkeypatch.setattr(dashboard,'_NATIVE_HISTORY_POINTS',False)
    monkeypatch.setattr(dashboard.json,'loads',decode)
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=('state.json','status.json'),journal_names=('signals.jsonl',)):
        result=dashboard._latest_committed_signal_rows(engine.state_dir,engine.state,
            day='2026-10-06',mode='all',maximum_scan_rows=100)
        assert {r['symbol'] for r in result} == {'2330','2317'}
        assert {r['signal_id'] for r in result} == {'committed'}
    assert appended


def test_single_mode_copy_budget_includes_later_enabled_model_grids(engine, monkeypatch):
    path = engine.state_dir / "signals.jsonl"
    market = engine._test_spec.market
    mode = engine.state["modes"][market]
    mode.update(session_date="2026-10-06", signal_id="selected", target_symbol_count=1)
    other = "later-model"
    engine.state["enabled_markets"] = [market, other]
    engine.state["modes"][other] = {
        "session_date": "2026-10-06", "signal_id": "later", "target_symbol_count": 1500,
    }
    selected = {"market": market, "session_date": "2026-10-06", "signal_id": "selected", "symbol": "2330"}
    later = [dict(market=other, session_date="2026-10-06", signal_id="later",
                  symbol=str(i), padding="x" * 6000) for i in range(1500)]
    path.write_text("".join(json.dumps(row) + "\n" for row in [selected, *later]))
    assert path.stat().st_size > 8 * 1024**2  # Old selected-mode budget loses 2330.
    engine._persist(_now(8, 59))
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json", "status.json"), journal_names=("signals.jsonl",)):
        rows = dashboard._latest_committed_signal_rows(engine.state_dir, engine.state,
            day="2026-10-06", mode=market, maximum_scan_rows=5000)
        assert rows == [selected]
        assert sync._CAPTURED_PAPER_TAILS.get()["copies"]["signals.jsonl"]["accepted"]


def test_latest_page_captures_signals_before_slow_independent_date_discovery(engine, monkeypatch):
    day, market = "2026-10-06", engine._test_spec.market
    engine.state["modes"][market].update(session_date=day, signal_id="committed", target_symbol_count=1)
    path = engine.state_dir / "signals.jsonl"
    row = dict(market=market, session_date=day, signal_id="committed", symbol="2330",
               target_weight=0.1, side="long", reference_price=100.0)
    path.write_text(json.dumps(row) + "\n")
    engine._persist(_now(8, 59))
    original = dashboard._available_session_dates
    def discovery(**options):
        copy = sync._CAPTURED_PAPER_TAILS.get()["copies"].get("signals.jsonl")
        assert copy is not None and copy["accepted"], "capture must precede independent discovery"
        with path.open("a") as stream:
            stream.write(json.dumps({**row, "signal_id": "not-acknowledged"}) + "\n")
        return original(**options)
    monkeypatch.setattr(dashboard, "_available_session_dates", discovery)
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json", "status.json"), journal_names=("signals.jsonl",)):
        page = dashboard.build_dashboard_signal_page(state_dir=engine.state_dir,
            start_date=day, end_date=day, mode=market, revision_scope="latest", limit=100)
        assert page["total"] == 1 and page["rows"][0]["signal_id"] == "committed"


@pytest.mark.parametrize("change", ["unrelated_unacked", "marks", "benchmark_marks", "owner", "roster", "state_rewrite"])
def test_captured_history_ignores_unrelated_ack_window_but_rejects_consumed_changes(engine, change):
    from contextlib import nullcontext
    expected = nullcontext() if change == "unrelated_unacked" else pytest.raises(sync.PaperReadChanged)
    with expected:
        with sync.committed_paper_history_read_guard(engine.state_dir, captured_commit_as_of=True) as scope:
            assert scope["enabled_markets"] == engine.state["enabled_markets"]
            if change in {"marks", "benchmark_marks"}:
                with (engine.state_dir / f"{change}.jsonl").open("a") as stream:
                    stream.write('{}\n')
            elif change == "owner":
                value = sync.read_json_object(engine.state_dir / sync.SERVICE_SYNC_FILENAME)
                value["engine_run_id"] = "different-owner"
                (engine.state_dir / sync.SERVICE_SYNC_FILENAME).write_text(json.dumps(value))
            elif change == "roster":
                value = sync.read_json_object(engine.state_dir / sync.SERVICE_SYNC_FILENAME)
                value["enabled_markets"] = ["different-mode"]
                (engine.state_dir / sync.SERVICE_SYNC_FILENAME).write_text(json.dumps(value))
            elif change == "state_rewrite":
                engine.state_path.write_bytes(engine.state_path.read_bytes())
            else:
                engine.update_readiness([engine._test_spec], now=_now(8, 59, 1))
                (engine.state_dir / sync.SERVICE_SYNC_DURABLE_ACK_FILENAME).unlink()


def _prime_verified_decision(engine):
    market = engine._test_spec.market
    row = dict(market=market, session_date="2026-10-06", signal_id="committed", symbol="2330")
    engine.state["modes"][market].update(session_date=row["session_date"], signal_id=row["signal_id"], target_symbol_count=1)
    path = engine.state_dir / "signals.jsonl"
    path.write_text(json.dumps(row) + "\n")
    engine._persist(_now(8, 59))
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json", "status.json"), journal_names=("signals.jsonl",)):
        assert dashboard._latest_committed_signal_rows(engine.state_dir, engine.state,
            day=row["session_date"], mode=market, maximum_scan_rows=100) == [row]
    return path, row


@pytest.mark.parametrize("damage", [None, "rewrite", "truncate", "replace", "owner", "unconsumed"])
def test_verified_signal_readset_reuse_never_authorizes_a_journal_prefix(engine, damage):
    from contextlib import nullcontext
    path, row = _prime_verified_decision(engine)
    with path.open("a") as stream:
        stream.write(json.dumps({**row, "signal_id": "new-not-acknowledged"}) + "\n")
    if damage == "rewrite":
        data = path.read_bytes().replace(b'2330', b'9999', 1); path.write_bytes(data)
    elif damage == "truncate":path.write_bytes(b'')
    elif damage == "replace":
        other=path.with_suffix('.other');other.write_bytes(path.read_bytes());other.replace(path)
    elif damage == "owner":
        marker=engine.state_dir/sync.SERVICE_SYNC_FILENAME
        value=sync.read_json_object(marker);value["engine_run_id"]="other-owner";marker.write_text(json.dumps(value))
    with (nullcontext() if damage is None else pytest.raises(sync.PaperReadChanged)):
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json", "status.json"), journal_names=("signals.jsonl",)):
            if damage != "unconsumed":
                result=dashboard._latest_committed_signal_rows(engine.state_dir,engine.state,
                    day=row["session_date"],mode=row["market"],maximum_scan_rows=100)
                assert result==[row]
                assert sync._CAPTURED_PAPER_TAILS.get()["copies"]["signals.jsonl"]["reused"]


def test_new_decision_never_reuses_incomplete_old_signal_bytes(engine):
    path,row=_prime_verified_decision(engine)
    newer={**row,"signal_id":"new-committed","symbol":"2317"}
    with path.open("a") as stream:stream.write(json.dumps(newer)+"\n")
    engine.state["modes"][row["market"]]["signal_id"]=newer["signal_id"]
    engine._persist(_now(8,59,1))
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json","status.json"),journal_names=("signals.jsonl",)):
        result=dashboard._latest_committed_signal_rows(engine.state_dir,engine.state,
            day=row["session_date"],mode=row["market"],maximum_scan_rows=100)
        assert result==[newer]
        assert not sync._CAPTURED_PAPER_TAILS.get()["copies"]["signals.jsonl"].get("reused")


def test_cached_gateway_body_is_not_fresh_when_raw_signal_is_ahead(engine):
    from test_public_dashboards import _test_server
    path,row=_prime_verified_decision(engine)
    server=_test_server();server.repo_root=engine.state_dir.parents[2]
    day=datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
    calls=[]
    def build():
        calls.append(True)
        rows=dashboard._latest_committed_signal_rows(engine.state_dir,engine.state,
            day=row["session_date"],mode=row["market"],maximum_scan_rows=100)
        return {'rows':rows,'total':len(rows)}
    def read():
        return server.cached_paper_json('tw',source_token='test',
            cache_key=f'tw-signals:start_date={day}&end_date={day}&revision_scope=latest:test',
            journal_names=('signals.jsonl',),ttl_seconds=2,cache_control='no-store',stale_grace_seconds=0,builder=build)
    try:
        first = read()
        assert json.loads(first.body)['rows']==[row]
        assert not first.retained_paper_view
        with path.open('a') as stream:stream.write(json.dumps({**row,'signal_id':'not-acknowledged'})+'\n')
        held = read()
        assert held.body == first.body and held.retained_paper_view
        assert len(calls)==1  # Do not parse unacknowledged bytes or stamp them fresh.
        engine._persist(_now(8, 59, 1))
        recovered = read()
        assert json.loads(recovered.body)['rows']==[row]
        assert not recovered.retained_paper_view and len(calls)==2
    finally:server.server_close()


@pytest.mark.parametrize("change", [None, "owner", "roster", "policy"])
def test_recent_event_frame_matches_minute_cadence_and_never_crosses_owner_or_policy(engine, monkeypatch, change):
    from test_public_dashboards import _test_server
    from scripts import serve_public_dashboards as module
    from types import SimpleNamespace
    server=_test_server();server.repo_root=engine.state_dir.parents[2];calls=[]
    def build(**options):
        calls.append(True)
        assert options["captured_commit_as_of"] is True
        return {'simulation_only':True,'production_order_possible':False,'rows':[],
                'as_of':'2026-11-13T10:00:00+08:00','state_revision':len(calls)}
    monkeypatch.setattr(module,'build_live_paper_events',build)
    try:
        before=json.loads(server.tw_live_events().body)
        if change in {'owner','roster'}:
            marker=engine.state_dir/sync.SERVICE_SYNC_FILENAME;value=sync.read_json_object(marker)
            value['engine_run_id' if change=='owner' else 'enabled_markets']='new-owner' if change=='owner' else ['new-mode']
            marker.write_text(json.dumps(value))
        elif change=='policy':
            previous=module.public_quote_display_policy().revision
            monkeypatch.setattr(module,'public_quote_display_policy',lambda:SimpleNamespace(revision=previous+'changed'))
        else:
            with (engine.state_dir/'events.jsonl').open('a') as stream:stream.write('{}\n')
        after=json.loads(server.tw_live_events().body)
        assert len(calls)==(1 if change is None else 2)
        assert (before==after) is (change is None)
    finally:server.server_close()


def test_recent_event_frame_rejects_owner_switch_during_capture(engine,monkeypatch):
    from test_public_dashboards import _test_server
    from scripts import serve_public_dashboards as module
    server=_test_server();server.repo_root=engine.state_dir.parents[2]
    def build(**options):
        marker=engine.state_dir/sync.SERVICE_SYNC_FILENAME;value=sync.read_json_object(marker)
        value['engine_run_id']='different-owner';marker.write_text(json.dumps(value))
        return {'rows':[]}
    monkeypatch.setattr(module,'build_live_paper_events',build)
    try:
        with pytest.raises(module.DashboardSnapshotChanged):server.tw_live_events()
    finally:server.server_close()


def test_captured_detail_retains_original_state_across_atomic_commits(engine):
    before = dashboard._object(engine.state_path)
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json", "status.json")) as receipt:
        assert receipt["state_revision"] == before["state_revision"]
        engine.update_readiness([engine._test_spec], now=_now(8, 59, 1))
        assert dashboard._object(engine.state_path) == before
        assert dashboard._object(engine.status_path)["state_revision"] == before["state_revision"]
    assert dashboard._object(engine.state_path)["state_revision"] > before["state_revision"]


def test_capture_keeps_descriptors_pinned_until_view_exit_to_prevent_inode_aba(engine, monkeypatch):
    original = sync.os.fdopen
    streams = []

    def tracked(*args, **kwargs):
        value = original(*args, **kwargs)
        streams.append(value)
        return value

    monkeypatch.setattr(sync.os, "fdopen", tracked)
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json", "status.json"), reads_journals=False) as receipt:
        pinned = [stream for stream in streams if not stream.closed]
        assert len(pinned) == 2
        expected = {tuple(value[:2]) for key, value in receipt["projection_generations"].items()
                    if key in {"state.json", "status.json"}}
        assert {(os.fstat(stream.fileno()).st_dev, os.fstat(stream.fileno()).st_ino) for stream in pinned} == expected
        for second in range(1, 4):
            engine.update_readiness([engine._test_spec], now=_now(8, 59, second))
        assert all(not stream.closed for stream in pinned)
    assert all(stream.closed for stream in streams)


@pytest.mark.parametrize("change", ["append", "truncate", "same_size_rewrite", "replace", "owner", "inplace_state"])
def test_captured_detail_rejects_consumed_source_mutations(engine, change):
    journal = engine.state_dir / "signals.jsonl"
    journal.write_text('{"test":1}\n')
    engine._persist(_now(8, 59))
    with pytest.raises(sync.PaperReadChanged):
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json", "status.json")):
            if change == "append":
                with journal.open("a") as handle:
                    handle.write('{"test":2}\n')
            elif change == "truncate":
                journal.write_text("")
            elif change == "same_size_rewrite":
                journal.write_text('{"test":2}\n')
            elif change == "replace":
                replacement = journal.with_suffix(".replacement")
                replacement.write_bytes(journal.read_bytes())
                replacement.replace(journal)
            elif change == "owner":
                marker = engine.state_dir / sync.SERVICE_SYNC_FILENAME
                value = json.loads(marker.read_bytes())
                value["engine_run_id"] = "other-owner"
                marker.write_text(json.dumps(value))
            else:
                engine.state_path.write_bytes(engine.state_path.read_bytes())


def test_capture_scope_does_not_leak_into_other_threads_or_after_failure(engine):
    original = dashboard._object(engine.state_path)
    seen = []
    with pytest.raises(RuntimeError):
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json", "status.json")):
            engine.update_readiness([engine._test_spec], now=_now(8, 59, 1))
            worker = threading.Thread(target=lambda: seen.append(dashboard._object(engine.state_path)))
            worker.start()
            worker.join(timeout=2)
            assert not worker.is_alive()
            assert dashboard._object(engine.state_path) == original
            raise RuntimeError("builder failed")
    assert seen[0]["state_revision"] > original["state_revision"]
    assert sync.captured_paper_object(engine.state_path) is None


def test_default_scope_still_fences_uncaptured_projection(engine):
    with pytest.raises(sync.PaperReadChanged):
        with sync.captured_paper_read_guard(engine.state_dir):
            engine.update_readiness([engine._test_spec], now=_now(8, 59, 1))


def test_legacy_capture_keeps_strict_generation_guard(tmp_path):
    root = tmp_path / "legacy"
    root.mkdir()
    with sync.captured_paper_read_guard(root) as receipt:
        assert receipt is None
        assert sync.captured_paper_object(root / "state.json") is None


def test_actual_gateway_cache_builds_one_pinned_commit_while_writer_advances(engine, monkeypatch):
    from test_public_dashboards import _test_server
    server = _test_server()
    root = engine.state_dir
    server.repo_root = root.parents[2]
    server.update_hub.paths["tw"] = (root / "service_sync.json", root / "status.json")
    before = engine.state["state_revision"]

    def build():
        captured = dashboard._object(engine.state_path)
        engine.update_readiness([engine._test_spec], now=_now(8, 59, 1))
        return {"revision": captured["state_revision"]}

    try:
        response = server.cached_paper_json("tw", source_token="test",
            cache_key="tw-positions:date:test", ttl_seconds=0, cache_control="no-store",
            stale_grace_seconds=0, builder=build)
        payload = json.loads(response.body)
        assert payload["revision"] == before
        assert payload["paper_view"]["state_revision"] == before
        assert payload["paper_view"]["as_of_committed_version"] is True
        assert "engine_run_id" not in payload["paper_view"]
        assert engine.state["state_revision"] > before
    finally:
        server.server_close()


@pytest.mark.parametrize("historical,permanent", [(False,False),(False,True),(True,True)])
def test_latest_day_gateway_admission_absorbs_bounded_writer_bursts_not_history(engine, monkeypatch, historical, permanent):
    from test_public_dashboards import _test_server
    from contextlib import contextmanager
    server = _test_server()
    server.repo_root = engine.state_dir.parents[2]
    original = sync.captured_paper_read_guard
    calls = []
    @contextmanager
    def racing(*args, **kwargs):
        calls.append(True)
        if permanent or len(calls) <= 3:
            raise sync.PaperReadChanged("captured paper journals changed")
        with original(*args, **kwargs) as receipt:
            yield receipt
    monkeypatch.setattr(sync, "captured_paper_read_guard", racing)
    monkeypatch.setattr(server, "_wait_for_paper_commit", lambda *a, **kw: False)
    day = "2000-01-01" if historical else datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
    def read():
        return server.cached_paper_json("tw", source_token="test",
            cache_key=f"tw-signals:start_date={day}&end_date={day}&revision_scope=latest:test",
            journal_names=("signals.jsonl",), ttl_seconds=0, cache_control="no-store",
            stale_grace_seconds=0, builder=lambda: {"coherent": True})
    try:
        if permanent:
            with pytest.raises(sync.PaperReadChanged):read()
            assert len(calls) == (2 if historical else 8)
        else:
            assert json.loads(read().body)["coherent"] is True
            assert len(calls) == 4
    finally:
        server.server_close()


def test_gateway_rejects_archive_mutation_even_with_pinned_state(engine, monkeypatch):
    from test_public_dashboards import _test_server
    server = _test_server()
    root = engine.state_dir
    server.repo_root = root.parents[2]
    server.update_hub.paths["tw"] = (root / "service_sync.json", root / "status.json")
    archive = root / "position_history/2026-08-13/mode.json"
    archive.parent.mkdir(parents=True)
    archive.write_text('{"positions":[]}')
    monkeypatch.setattr(server, "_wait_for_paper_commit", lambda _p: None)
    def build():
        dashboard._object(archive)
        archive.write_text('{"positions":[], "changed":true}')
        return {"rows": []}
    try:
        with pytest.raises(sync.PaperReadChanged, match="dependency"):
            server.cached_paper_json("tw", source_token="test", cache_key="tw-positions:test",
                ttl_seconds=0, cache_control="no-store", stale_grace_seconds=0, builder=build)
        assert not any(key.startswith("tw-positions:") for key in server._cache)
    finally:
        server.server_close()


def test_gateway_ignores_archive_not_consumed_by_this_view(engine):
    from test_public_dashboards import _test_server
    server = _test_server()
    root = engine.state_dir
    server.repo_root = root.parents[2]
    server.update_hub.paths["tw"] = (root / "service_sync.json", root / "status.json")
    archive = root / "position_history/2026-08-13/other_mode.json"
    archive.parent.mkdir(parents=True)
    archive.write_text('{"positions":[]}')

    def build():
        value = dashboard._object(engine.state_path)
        archive.write_text('{"positions":[], "changed":true}')
        return {"revision": value["state_revision"]}

    try:
        response = server.cached_paper_json("tw", source_token="test", cache_key="tw-signals:test",
            ttl_seconds=0, cache_control="no-store", stale_grace_seconds=0, builder=build)
        assert json.loads(response.body)["paper_view"]["as_of_committed_version"] is True
    finally:
        server.server_close()


def test_gateway_projection_view_is_not_invalidated_by_unread_curve_updates(engine):
    from test_public_dashboards import _test_server
    server = _test_server()
    root = engine.state_dir
    server.repo_root = root.parents[2]
    curve = root / "marks.jsonl"
    curve.write_text("")
    engine._persist(_now(8, 59))
    server.update_hub.paths["tw"] = (root / "service_sync.json", root / "status.json", curve)

    def build():
        value = dashboard._object(engine.state_path)
        with curve.open("a") as handle:
            handle.write('{}\n')
        return {"revision": value["state_revision"]}

    try:
        response = server.cached_paper_json("tw", source_token="test", cache_key="tw-positions:test",
            projection_only=True, ttl_seconds=0, cache_control="no-store", stale_grace_seconds=0, builder=build)
        assert json.loads(response.body)["paper_view"]["as_of_committed_version"] is True
    finally:
        server.server_close()


def test_captured_read_rejects_previously_missing_archive_becoming_present(engine):
    archive = engine.state_dir / "position_history/2026-08-13/mode.json"
    with pytest.raises(sync.PaperReadChanged, match="dependency"):
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json", "status.json")):
            assert dashboard._signal_position_source_signature(archive) is None
            archive.parent.mkdir(parents=True)
            archive.write_text('{"positions":[]}')


def test_captured_read_rejects_added_archive_in_consumed_inventory(engine):
    archive = engine.state_dir / "position_history/2026-08-13/mode.json"
    archive.parent.mkdir(parents=True)
    archive.write_text('{"positions":[]}')
    with pytest.raises(sync.PaperReadChanged, match="dependency"):
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json", "status.json")):
            assert dashboard._position_history_source_signature(engine.state_dir)
            archive.with_name("new_mode.json").write_text('{"positions":[]}')


def test_explicit_date_positions_are_projection_only_not_journal_readers(engine, monkeypatch):
    archive = engine.state_dir / "position_history/2026-08-13/mode.json"
    archive.parent.mkdir(parents=True)
    archive.write_text(json.dumps({"session_date": "2026-08-13", "positions": [{
        "position_id": "test", "market": engine._test_spec.market, "symbol": "2330",
        "session_date": "2026-08-13", "signed_shares": 1000, "target_weight": 0.1,
    }]}))
    journal = engine.state_dir / "fills.jsonl"
    journal.write_text('{"test":1}\n')
    engine._persist(_now(8, 59))
    original_open = dashboard.open_paper_journal

    def no_journal_read(path, *args, **kwargs):
        assert Path(path).suffix != ".jsonl", "projection-only positions consumed a journal"
        return original_open(path, *args, **kwargs)

    def no_journal_index(*args, **kwargs):
        pytest.fail("projection-only positions used journal date discovery")

    monkeypatch.setattr(dashboard, "open_paper_journal", no_journal_read)
    monkeypatch.setattr(dashboard, "_ledger_session_index", no_journal_index)
    expected = dashboard.build_dashboard_position_page(state_dir=engine.state_dir, session_date="2026-08-13")
    with sync.captured_paper_read_guard(engine.state_dir,
            projection_names=("state.json", "status.json"), reads_journals=False):
        with journal.open("a") as handle:
            handle.write('{"test":2}\n')
        actual = dashboard.build_dashboard_position_page(state_dir=engine.state_dir, session_date="2026-08-13")
    assert actual == expected


@pytest.mark.parametrize("changed", ["fills.jsonl", "signals.jsonl"])
def test_signal_scope_fences_only_its_consumed_journal(engine, changed):
    for name in ("signals.jsonl", "fills.jsonl"):
        (engine.state_dir / name).write_text('{"test":1}\n')
    engine._persist(_now(8, 59))

    def read():
        with sync.captured_paper_read_guard(engine.state_dir,
                projection_names=("state.json", "status.json"), journal_names=("signals.jsonl",)):
            with (engine.state_dir / changed).open("a") as handle:
                handle.write('{"test":2}\n')

    if changed == "signals.jsonl":
        with pytest.raises(sync.PaperReadChanged, match="journals changed"):
            read()
    else:
        read()


def test_journal_scope_preserves_both_head_and_enrollment_keys():
    keys = {"signals.jsonl": [1], "fills.jsonl": [2],
            "journal_heads/signals.jsonl.json": [3], "journal_heads/signals.jsonl.enrolled": [4],
            "journal_heads/fills.jsonl.json": [5]}
    assert sync.scoped_paper_journal_generations(keys, ("signals.jsonl",)) == {
        key: value for key, value in keys.items() if "signals.jsonl" in key}
    with pytest.raises(sync.PaperReadChanged):
        sync.scoped_paper_journal_generations({}, ("signals.jsonl",))


@pytest.mark.parametrize("changed", ["fills.jsonl", "marks.jsonl"])
def test_compact_status_only_fences_journals_it_actually_reads(engine, monkeypatch, changed):
    for name in ("fills.jsonl", "marks.jsonl"):
        (engine.state_dir / name).write_text("")
    # This is a commit-fence test. An isolated code release has no production
    # exchange-calendar store; select a date from the fixture's own state.
    engine.state["modes"][engine._test_spec.market]["session_date"] = _now(8, 59).date().isoformat()
    engine._persist(_now(8, 59))
    original = dashboard._tail_for_session
    mutated = []

    def read(*args, **kwargs):
        result = original(*args, **kwargs)
        if not mutated:
            mutated.append(True)
            with (engine.state_dir / changed).open("a") as handle:
                handle.write('{}\n')
        return result

    monkeypatch.setattr(dashboard, "_tail_for_session", read)

    def snapshot():
        return dashboard.build_dashboard_snapshot(state_dir=engine.state_dir,
            now=_now(8, 59), include_position_rows=False, include_order_fill_rows=False,
            include_ledger_session_dates=False, require_committed_revision=True, captured_commit_as_of=True,
            _opening_attempt_rows=[])

    if changed == "marks.jsonl":
        with pytest.raises(dashboard.DashboardSnapshotChanged, match="commit changed"):
            snapshot()
    else:
        assert snapshot()["_captured_commit_as_of"] is True
    assert mutated
