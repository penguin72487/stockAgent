from __future__ import annotations

import hashlib
import json
import os
from http.client import HTTPConnection
from pathlib import Path
import threading

import pytest

from stockagent.live import tw_day_trade_live_snapshot as live
from stockagent.live import tw_day_trade_live_events as live_events
from stockagent.live.tw_day_trade_service_sync import (
    PaperReadChanged, SERVICE_SYNC_DURABLE_ACK_CONTRACT, paper_projection_generations, paper_journal_generations,
)


def _write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")


@pytest.fixture
def committed(tmp_path):
    envelope = {"schema_version": 1, "simulation_only": True, "production_order_possible": False,
                "engine_run_id": "run", "state_revision": 7, "content_revision": 5}
    mode = {"market": "m", "label": "策略", "session_date": "2026-10-28", "engine_status": "active",
            "open_position_count": 1, "readiness_error": "private failure details",
            "signal_id": "private-mode-signal", "entry_fill_outcome": "partial", "entry_requested_shares": 2000,
            "entry_filled_shares": 1000, "entry_unfilled_shares": 1000,
            "initial_capital_twd": 10000, "total_equity_twd": 10010}
    row = {"market": "m", "symbol": "2330", "session_date": "2026-10-28", "signed_shares": 1000,
           "filled_shares": 1000, "entry_price": 999, "signal_id": "private-id", "password": "secret"}
    _write(tmp_path / "status.json", {**envelope, "updated_at": "2026-10-28T09:00:01+08:00", "modes": {"m": mode}})
    _write(tmp_path / "positions.json", {**envelope, "generated_at": "2026-10-28T09:00:01+08:00",
           "modes": {"m": {"market": "m", "open_position_count": 1, "positions": [row]}}})
    for filename, event in {
        "orders.jsonl": {"market": "m", "symbol": "2330", "session_date": "2026-10-28",
                         "recorded_at": "2026-10-28T09:00:01+08:00", "status": "submitted", "quantity": 1000},
        "fills.jsonl": {"market": "m", "symbol": "2330", "session_date": "2026-10-28",
                        "recorded_at": "2026-10-28T09:00:02+08:00", "quantity": 1000, "price": 999,
                        "simulation_replay": True, "password": "private fill secret"},
        "events.jsonl": {"market": "m", "session_date": "2026-10-28", "recorded_at": "2026-10-28T09:00:03+08:00",
                         "event": "signal_registered", "error": "private diagnostic"},
    }.items():
        (tmp_path / filename).write_text(json.dumps(event) + "\n")
    ack = {"contract": SERVICE_SYNC_DURABLE_ACK_CONTRACT, "commit_id": "commit"}
    receipt = {**envelope, "durability_ack": ack, "projection_generations": paper_projection_generations(tmp_path),
               "journal_generations": paper_journal_generations(tmp_path), "enabled_markets": ["m"],
               "published_at": "2026-10-28T09:00:04+08:00"}
    _write(tmp_path / "service_sync.json", receipt)
    st = (tmp_path / "service_sync.json").stat()
    _write(tmp_path / "service_sync_durable_ack.json", {"schema_version": 1, "durability_ack": ack,
            "engine_run_id": "run", "state_revision": 7, "content_revision": 5,
            "marker_generation": [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]})
    return tmp_path


def test_acknowledged_projection_is_sanitized_and_preserves_complete_open_positions(committed):
    snapshot = live.build_live_paper_snapshot(state_dir=committed)
    assert snapshot["state_revision"] == 7
    assert snapshot["scope"] == "committed_open_positions_only"
    assert snapshot["engine_generation"] == hashlib.sha256(b"public_paper_engine_v1:run").hexdigest()[:32]
    mode = snapshot["modes"][0]
    from stockagent.live.public_dashboards import public_paper_signal_key
    assert mode["public_signal_key"] == public_paper_signal_key({"market": "m", "session_date": "2026-10-28",
                                                              "signal_id": "private-mode-signal"})
    assert mode["entry_fill_outcome"] == "partial"
    assert mode["entry_requested_shares"] == 2000 and mode["entry_unfilled_shares"] == 1000
    assert snapshot["modes"][0]["open_position_count"] == len(snapshot["rows"]) == 1
    assert snapshot["modes"][0]["readiness_error"] == "unavailable"
    assert snapshot["rows"][0]["symbol"] == "2330"
    body = json.dumps(snapshot)
    assert "private-id" not in body and "private-mode-signal" not in body and "secret" not in body and "private failure details" not in body
    assert snapshot["rows"][0]["entry_price"] is None
    owner = live.build_live_paper_snapshot(state_dir=committed, private_prices=True)
    assert owner["rows"][0]["entry_price"] == 999
    assert "secret" not in json.dumps(owner)


def test_live_mode_retains_nontrade_disclosure_from_same_commit(committed, monkeypatch):
    original = live._read_once
    def read(root):
        receipt, files = original(root)
        files["status.json"]["modes"]["m"].update(nontrade_settlement_count=2,
            nontrade_settlement_shares=2000, cumulative_nontrade_settlement_net_pnl_twd=-100.)
        return receipt, files
    monkeypatch.setattr(live, "_read_once", read)
    mode = live.build_live_paper_snapshot(state_dir=committed)["modes"][0]
    assert mode["nontrade_settlement_count"] == 2
    assert mode["nontrade_settlement_shares"] == 2000
    assert mode["cumulative_nontrade_settlement_net_pnl_twd"] == -100.


@pytest.mark.parametrize("damage", ["missing_ack", "wrong_ack", "ahead", "missing_generation", "unsafe_receipt"])
def test_unacknowledged_or_ahead_files_are_never_published(committed, monkeypatch, damage):
    monkeypatch.setattr(live, "_PAPER_COMMIT_WAIT_SECONDS", 0.)
    if damage == "missing_ack":
        (committed / "service_sync_durable_ack.json").unlink()
    elif damage == "wrong_ack":
        _write(committed / "service_sync_durable_ack.json", {})
    elif damage == "ahead":
        _write(committed / "positions.json", {"state_revision": 8})
    elif damage == "missing_generation":
        original = live.load_service_sync
        monkeypatch.setattr(live, "load_service_sync", lambda root: {**original(root), "projection_generations": {}})
    else:
        original = live.load_service_sync
        monkeypatch.setattr(live, "load_service_sync", lambda root: {**original(root), "production_order_possible": True})
    with pytest.raises(PaperReadChanged):
        live.build_live_paper_snapshot(state_dir=committed)


def test_mixed_revision_is_rejected_even_if_file_metadata_matches_receipt(committed, monkeypatch):
    monkeypatch.setattr(live, "_PAPER_COMMIT_WAIT_SECONDS", 0.)
    old_load = live.load_service_sync
    changed = json.loads((committed / "positions.json").read_text())
    changed["state_revision"] = 8
    _write(committed / "positions.json", changed)
    monkeypatch.setattr(live, "load_service_sync", lambda root: {
        **old_load(root), "projection_generations": paper_projection_generations(root)})
    with pytest.raises(PaperReadChanged):
        live.build_live_paper_snapshot(state_dir=committed)


def test_replace_during_capture_is_rejected_not_a_mixed_view(committed, monkeypatch):
    monkeypatch.setattr(live, "_PAPER_COMMIT_WAIT_SECONDS", 0.)
    original = live.os.fstat
    changed = False

    def replace(fd):
        nonlocal changed
        info = original(fd)
        if not changed and info.st_ino == (committed / "positions.json").stat().st_ino:
            changed = True
            new = committed / "replacement.json"
            new.write_bytes((committed / "positions.json").read_bytes())
            os.replace(new, committed / "positions.json")
        return info

    monkeypatch.setattr(live.os, "fstat", replace)
    with pytest.raises(PaperReadChanged):
        live.build_live_paper_snapshot(state_dir=committed)


def test_snapshot_during_slow_commit_waits_for_one_new_ack_instead_of_redecoding(committed, monkeypatch):
    from types import SimpleNamespace

    projection = json.loads((committed / "positions.json").read_text())
    projection["state_revision"] = 8
    _write(committed / "positions.json", projection)  # Writer only published one projection.
    now, reads, completed = 0., [], False
    read_once = live._read_once

    def read(root):
        reads.append(now)
        return read_once(root)

    def tick(delay):
        nonlocal now, completed
        now += delay
        if not completed and now >= .42:
            completed = True
            status = json.loads((committed / "status.json").read_text())
            _write(committed / "status.json", {**status, "state_revision": 8})
            receipt = json.loads((committed / "service_sync.json").read_text())
            receipt.update(state_revision=8, projection_generations=paper_projection_generations(committed),
                           durability_ack={**receipt["durability_ack"], "commit_id": "second"})
            _write(committed / "service_sync.json", receipt)
            _acknowledge_current_journals(committed)

    monkeypatch.setattr(live, "_read_once", read)
    monkeypatch.setattr(live, "time", SimpleNamespace(monotonic=lambda: now, sleep=tick))
    view = live.build_live_paper_snapshot(state_dir=committed)
    assert view["state_revision"] == 8 and len(view["rows"]) == 1
    assert reads == [0., pytest.approx(.42)]


def test_mode_counts_cannot_silently_hide_positions(committed, monkeypatch):
    original = live._read_once

    def read(root):
        receipt, files = original(root)
        files["positions.json"]["modes"]["m"]["positions"] = []
        return receipt, files

    monkeypatch.setattr(live, "_read_once", read)
    with pytest.raises(PaperReadChanged):
        live.build_live_paper_snapshot(state_dir=committed)


def test_recent_committed_paper_events_keep_replay_and_strip_private_content(committed):
    result = live_events.build_live_paper_events(state_dir=committed)
    assert result["scope"] == "recent_committed_events_only"
    assert [row["event_kind"] for row in result["rows"]] == ["notice", "fill", "order"]
    assert result["rows"][1]["replay"] is True
    assert result["rows"][1]["status"] == "filled"
    assert "private" not in json.dumps(result)


def _acknowledge_current_journals(root):
    receipt = json.loads((root / "service_sync.json").read_text())
    receipt["journal_generations"] = paper_journal_generations(root)
    _write(root / "service_sync.json", receipt)
    info = (root / "service_sync.json").stat()
    _write(root / "service_sync_durable_ack.json", {"schema_version": 1,
        "durability_ack": receipt["durability_ack"], "engine_run_id": receipt["engine_run_id"],
        "state_revision": receipt["state_revision"], "content_revision": receipt["content_revision"],
        "marker_generation": [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]})


@pytest.mark.parametrize("route", ["live-snapshot", "live-events"])
def test_gateway_retains_only_verified_same_scope_during_durable_ack_gap(committed, monkeypatch, route):
    """Real HTTP, projection/journal checks and ACK; never read the unacked value."""
    from shutil import copytree
    from scripts import serve_public_dashboards as gateway
    from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource
    from test_public_dashboards import _test_server

    server = _test_server(audience="public")
    server.repo_root = committed / "repo"
    source = server.repo_root / "artifacts/live/tw_day_trade_simulation"
    copytree(committed, source, ignore=lambda _path, _names: {"repo"})
    server.public_quote_source = OfficialDailyQuoteSource(server.repo_root / "no-provider-data")
    monkeypatch.setattr(server, "tw_execution_notification", lambda: pytest.fail("unrelated catalog read"))
    monkeypatch.setattr(live.time, "sleep", lambda _: None)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    connection = HTTPConnection(*server.server_address, timeout=3)

    def get(etag=None):
        headers = {"If-None-Match": etag} if etag else {}
        connection.request("GET", f"/tw-day-trade/api/{route}", headers=headers)
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), response.read()

    def advance_marker():
        receipt = json.loads((source / "service_sync.json").read_text())
        receipt["state_revision"] += 1
        receipt["content_revision"] += 1
        receipt["published_at"] = "2026-10-28T09:00:08+08:00"
        receipt["durability_ack"]["commit_id"] += "-next"
        for name in ("status.json", "positions.json"):
            path = source / name
            projection = json.loads(path.read_text())
            projection.update(state_revision=receipt["state_revision"], content_revision=receipt["content_revision"])
            _write(path, projection)
        with (source / "events.jsonl").open("a") as handle:
            handle.write('{"market":"m","event":"next_ack","recorded_at":"2026-10-28T09:00:08+08:00"}\n')
        receipt["projection_generations"] = paper_projection_generations(source)
        _write(source / "service_sync.json", receipt)

    try:
        advance_marker()
        assert get()[0] == 503  # cold instance cannot fake readiness
        _acknowledge_current_journals(source)
        status, headers, baseline = get()
        assert status == 200 and json.loads(baseline)["state_revision"] == 8
        assert headers["Cache-Control"] == "no-store"
        etag = headers["ETag"]
        assert get(etag)[0] == 304

        # A regular public client polls once a minute. The previous, verified
        # minute must still be explicitly retainable if a new ACK is in flight.
        with server._cache_lock:
            for entry in server._cache.values():
                entry.published_at -= 50
        advance_marker()
        status, headers, body = get(etag)
        assert status == 200 and headers["X-StockAgent-Paper-View"] == "retained"
        assert body == baseline  # no synthetic timestamp, revision or newer rows
        policy = gateway.public_quote_display_policy
        with monkeypatch.context() as isolated:
            from types import SimpleNamespace
            isolated.setattr(gateway, "public_quote_display_policy",
                             lambda: SimpleNamespace(revision=policy().revision + "-changed"))
            assert get()[0] == 503  # a rights/policy change cannot use that body
        marker = source / "service_sync.json"
        original_marker = json.loads(marker.read_text())
        _write(marker, dict(original_marker, modes={"m": {"session_date": "2026-10-29"}}))
        assert get()[0] == 503  # same wall day, but a new engine trading session
        _write(marker, original_marker)
        with server._cache_lock:
            for entry in server._cache.values():
                age = gateway.RECENT_EVENTS_RETAIN_SECONDS if route == "live-events" else gateway.LIVE_PAPER_RETAIN_SECONDS
                entry.published_at -= age + 1
        assert get()[0] == 503  # failed reads never extend retention

        _acknowledge_current_journals(source)
        status, headers, body = get(etag)
        assert status == 200 and "X-StockAgent-Paper-View" not in headers
        assert json.loads(body)["state_revision"] == 9
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        worker.join(timeout=2)


@pytest.mark.parametrize("names", [("fills.jsonl",), ("fills.jsonl", "orders.jsonl"),
                                   ("fills.jsonl", "orders.jsonl", "events.jsonl")])
def test_recent_events_use_canonical_immutable_reader_and_same_ack(committed, monkeypatch, names):
    from stockagent.live.paper_journal import publish_snapshot
    before = live_events.build_live_paper_events(state_dir=committed)
    for name in names:
        publish_snapshot(committed / name, operation="seed")
    _acknowledge_current_journals(committed)
    opened = []
    original = live_events.open_paper_journal_range
    def canonical(path, *args, **kwargs):
        opened.append(path.name)
        return original(path, *args, **kwargs)
    monkeypatch.setattr(live_events, "open_paper_journal_range", canonical)
    after = live_events.build_live_paper_events(state_dir=committed)
    assert after == before
    assert set(opened) == set(names)
    assert "private" not in json.dumps(after)


def test_recent_event_commit_change_during_capture_is_not_published(committed, monkeypatch):
    original = live_events.load_service_sync
    calls = []
    def moving(root):
        receipt = dict(original(root))
        calls.append(True)
        receipt["state_revision"] += len(calls)
        return receipt
    monkeypatch.setattr(live_events, "load_service_sync", moving)
    monkeypatch.setattr(live_events.time, "sleep", lambda _: None)
    with pytest.raises(PaperReadChanged, match="recent events unavailable"):
        live_events.build_live_paper_events(state_dir=committed)


def test_recent_events_as_of_view_allows_newer_commit_but_not_changed_journals(committed, monkeypatch):
    original = live_events.load_service_sync
    before = original(committed)
    def newer(root):
        receipt = original(root)
        updated = dict(receipt)
        updated["state_revision"] += 1
        _write(root / "service_sync.json", updated)
        _acknowledge_current_journals(root)
        return receipt
    monkeypatch.setattr(live_events, "load_service_sync", newer)
    result = live_events.build_live_paper_events(state_dir=committed, captured_commit_as_of=True)
    assert result["state_revision"] == before["state_revision"]
    assert result["as_of_committed_version"] is True
    assert len(result["rows"]) == 3


@pytest.mark.parametrize("rewrite", [False, True])
def test_recent_events_copy_before_decode_allows_only_unchanged_consumed_bytes(committed, monkeypatch, rewrite):
    original = json.loads
    changed = []
    path = committed / 'fills.jsonl'
    def decode(value, *args, **kwargs):
        if not changed and isinstance(value, bytes) and b'"market": "m"' in value:
            changed.append(True)
            if rewrite:
                with path.open('r+b') as handle: handle.write(b'{"market": "x"')
            else:
                with path.open('ab') as handle: handle.write(b'{"market":"m","quantity":9000}\n')
        return original(value, *args, **kwargs)
    monkeypatch.setattr(live_events.json,'loads',decode)
    if rewrite:
        with pytest.raises(PaperReadChanged, match='read-set'):
            live_events._capture(committed,allow_newer_commit=True)
    else:
        receipt, rows=live_events._capture(committed,allow_newer_commit=True)
        assert receipt['state_revision']==7 and len(rows)==3
        assert all(row.get('quantity')!=9000 for row in rows)
    assert changed


@pytest.mark.parametrize("changed", ["marks.jsonl", "fills.jsonl"])
def test_recent_events_as_of_scope_only_reads_its_three_journals(committed, monkeypatch, changed):
    original = live_events.load_service_sync

    def append_after_admission(root):
        receipt = original(root)
        with (root / changed).open("a") as handle:
            handle.write('{}\n')
        return receipt

    monkeypatch.setattr(live_events, "load_service_sync", append_after_admission)
    if changed == "fills.jsonl":
        with pytest.raises(PaperReadChanged):
            live_events._capture(committed, allow_newer_commit=True)
    else:
        _, rows = live_events._capture(committed, allow_newer_commit=True)
        assert len(rows) == 3


def test_recent_events_as_of_view_does_not_ignore_owner_change(committed, monkeypatch):
    original = live_events.load_service_sync
    def switched(root):
        receipt = original(root)
        updated = dict(receipt)
        updated["engine_run_id"] = "different-engine"
        _write(root / "service_sync.json", updated)
        _acknowledge_current_journals(root)
        return receipt
    monkeypatch.setattr(live_events, "load_service_sync", switched)
    monkeypatch.setattr(live_events.time, "sleep", lambda _: None)
    # Every attempt observes another distinct owner, never a stable new view.
    count = [0]
    def always_switched(root):
        receipt = original(root)
        count[0] += 1
        updated = dict(receipt)
        updated["engine_run_id"] = f"different-engine-{count[0]}"
        _write(root / "service_sync.json", updated)
        _acknowledge_current_journals(root)
        return receipt
    monkeypatch.setattr(live_events, "load_service_sync", always_switched)
    with pytest.raises(PaperReadChanged):
        live_events.build_live_paper_events(state_dir=committed, captured_commit_as_of=True)


def test_recent_events_wait_for_real_ack_barrier_without_relaxing_capture(committed, monkeypatch):
    original = live_events._capture
    elapsed, waits, calls = [0.0], [], []
    def delayed(root, **options):
        calls.append(elapsed[0])
        if elapsed[0] < 0.8:
            raise PaperReadChanged("journal commit is not durably acknowledged")
        return original(root, **options)
    def sleep(seconds):
        waits.append(seconds)
        elapsed[0] += seconds
    monkeypatch.setattr(live_events, "_capture", delayed)
    monkeypatch.setattr(live_events.time, "sleep", sleep)
    result = live_events.build_live_paper_events(state_dir=committed, captured_commit_as_of=True)
    assert len(result["rows"]) == 3
    assert 0.8 <= elapsed[0] < 1.0
    assert max(waits) <= 0.2 and len(calls) <= 16


def test_recent_events_first_success_has_no_retry_wait(committed, monkeypatch):
    monkeypatch.setattr(live_events.time, "sleep", lambda _: pytest.fail("successful read must not wait"))
    assert len(live_events.build_live_paper_events(state_dir=committed, captured_commit_as_of=True)["rows"]) == 3


def test_recent_immutable_tail_seeks_across_chunks_without_loading_history(committed, monkeypatch):
    from stockagent.live import paper_journal
    path = committed / "fills.jsonl"
    original = path.read_bytes()
    prefix = json.dumps({"market": "m", "padding": "x" * (4 * 1024**2)}).encode() + b"\n"
    path.write_bytes(prefix + original)
    _acknowledge_current_journals(committed)
    before = live_events.build_live_paper_events(state_dir=committed)
    paper_journal.publish_snapshot(path, operation="seed")
    _acknowledge_current_journals(committed)
    read = paper_journal.JournalSnapshot.read_chunk
    chunks = []
    def capture(snapshot, number):
        chunks.append(number)
        return read(snapshot, number)
    monkeypatch.setattr(paper_journal.JournalSnapshot, "read_chunk", capture)
    after = live_events.build_live_paper_events(state_dir=committed)
    assert after == before
    assert len(set(chunks)) >= 2
    assert "padding" not in json.dumps(after)


@pytest.mark.parametrize("width", [20, 350])
def test_recent_events_verify_only_needed_managed_tail_and_match_full_oracle(committed, monkeypatch, width):
    from stockagent.live import paper_journal
    path=committed/"fills.jsonl"
    path.write_bytes(b"")
    paper_journal.publish_snapshot(path, operation="seed")
    for n in range(10):
        block=b"".join((json.dumps({"market":"m","symbol":str(i),"quantity":1,"padding":"x"*width})+"\n").encode()
                       for i in range(25*n,25*n+25))
        paper_journal.append_paper_journal(path,block)
    _acknowledge_current_journals(committed)
    monkeypatch.setattr(live_events,"_INITIAL_TAIL_BYTES",live_events._MAX_TAIL_BYTES)
    expected=live_events.build_live_paper_events(state_dir=committed)
    requested=[]
    opener=live_events.open_paper_journal_range
    def bounded(path,*,minimum_offset):
        requested.append(path.stat().st_size-minimum_offset)
        return opener(path,minimum_offset=minimum_offset)
    monkeypatch.setattr(live_events,"open_paper_journal_range",bounded)
    monkeypatch.setattr(live_events,"_INITIAL_TAIL_BYTES",8192)
    assert live_events.build_live_paper_events(state_dir=committed)==expected
    assert requested[0]==8192 and max(requested)<path.stat().st_size
    assert (len(requested)>1)==(width>20)


@pytest.mark.parametrize("padding", [0, 2000, 30000])
def test_adaptive_recent_tail_retains_exact_original_window_rows(committed, monkeypatch, padding):
    path = committed / "fills.jsonl"
    rows = [{"market": "m", "symbol": str(index), "quantity": index,
             "recorded_at": "2026-10-28T09:00:02+08:00", "padding": "台" * padding}
            for index in range(80)]
    path.write_text(''.join(json.dumps(row, ensure_ascii=False) + '\n' for row in rows), encoding='utf-8')
    _acknowledge_current_journals(committed)
    monkeypatch.setattr(live_events, "_INITIAL_TAIL_BYTES", live_events._MAX_TAIL_BYTES)
    expected = live_events.build_live_paper_events(state_dir=committed)
    monkeypatch.setattr(live_events, "_INITIAL_TAIL_BYTES", 64 * 1024)
    original_open = live_events.os.fdopen
    byte_counts = []

    def tracked_open(*args, **kwargs):
        stream = original_open(*args, **kwargs)
        measured = [0]
        byte_counts.append(measured)

        class Measured:
            def read(self, size=-1):
                value = stream.read(size)
                measured[0] += len(value)
                return value

            def __getattr__(self, key):
                return getattr(stream, key)

        return Measured()

    monkeypatch.setattr(live_events.os, "fdopen", tracked_open)
    assert live_events.build_live_paper_events(state_dir=committed) == expected
    assert byte_counts and all(count[0] <= live_events._MAX_TAIL_BYTES for count in byte_counts)


def test_corrupt_immutable_event_chunk_never_falls_back_to_raw_projection(committed, monkeypatch):
    from stockagent.live import paper_journal
    paper_journal.publish_snapshot(committed / "fills.jsonl", operation="seed")
    _acknowledge_current_journals(committed)
    calls = []
    def corrupt(*args):
        calls.append(True)
        raise ValueError("immutable chunk corrupt")
    monkeypatch.setattr(paper_journal.JournalSnapshot, "read_chunk", corrupt)
    monkeypatch.setattr(live_events.time, "sleep", lambda _: None)
    with pytest.raises(PaperReadChanged, match="recent events unavailable"):
        live_events.build_live_paper_events(state_dir=committed)
    assert calls


@pytest.mark.parametrize("damage", ["ahead", "missing_generation", "immutable_layout", "unsafe"])
def test_recent_events_fail_closed_on_generation_or_contract_change(committed, monkeypatch, damage):
    monkeypatch.setattr(live_events.time, "sleep", lambda _: None)
    original = live_events.load_service_sync
    if damage == "ahead":
        with (committed / "fills.jsonl").open("a") as stream:
            stream.write('{}\n')
    elif damage == "missing_generation":
        monkeypatch.setattr(live_events, "load_service_sync", lambda root: {**original(root), "journal_generations": {}})
    elif damage == "immutable_layout":
        monkeypatch.setattr(live_events, "load_service_sync", lambda root: {**original(root),
            "journal_generations": {**original(root)["journal_generations"], "journal_heads/fills.jsonl.json": [1]}})
    else:
        monkeypatch.setattr(live_events, "load_service_sync", lambda root: {**original(root), "simulation_only": False})
    with pytest.raises(PaperReadChanged):
        live_events.build_live_paper_events(state_dir=committed)


@pytest.mark.parametrize("advance", [False, True])
def test_cold_snapshot_retries_once_per_new_durable_ack_only(committed, monkeypatch,advance):
    from shutil import copytree
    from scripts import serve_public_dashboards as gateway
    from test_public_dashboards import _test_server
    server = _test_server(audience="public")
    server.repo_root = committed/"repo"
    source = server.repo_root/"artifacts/live/tw_day_trade_simulation"
    copytree(committed,source,ignore=lambda _p,_n: {"repo"})
    _acknowledge_current_journals(source)
    calls=[]
    def build(**kwargs):
        calls.append(1)
        if len(calls)==1:
            if advance:
                receipt=json.loads((source/"service_sync.json").read_text())
                receipt["state_revision"]+=1
                receipt["durability_ack"]["commit_id"]+="-next"
                for name in ("status.json","positions.json"):
                    body=json.loads((source/name).read_text())
                    body["state_revision"]=receipt["state_revision"]
                    _write(source/name,body)
                receipt["projection_generations"]=paper_projection_generations(source)
                _write(source/"service_sync.json",receipt)
                _acknowledge_current_journals(source)
            raise live.PaperReadChanged("commit raced")
        return live.build_live_paper_snapshot(**kwargs)
    monkeypatch.setattr(gateway,"build_live_paper_snapshot",build)
    try:
        if advance:
            assert json.loads(server.tw_live_snapshot().body)["state_revision"] == 8
            assert len(calls)==2
        else:
            with pytest.raises(live.PaperReadChanged):
                server.tw_live_snapshot()
            assert len(calls)==1
    finally:
        server.server_close()


def test_public_gateway_serves_committed_live_snapshot_without_scanning_journals(committed, monkeypatch):
    from scripts import serve_public_dashboards as gateway
    monkeypatch.setattr(gateway, "build_live_paper_snapshot", lambda **_: live.build_live_paper_snapshot(state_dir=committed))
    monkeypatch.setattr(gateway, "build_live_paper_events", lambda **_: live_events.build_live_paper_events(state_dir=committed))
    monkeypatch.setattr(gateway, "committed_paper_read_guard", lambda *_: pytest.fail("must not require a journal scan"))
    # The route's owner-scoped cache key reads the canonical repository marker;
    # the builder above deliberately retains this test's compact fixture.
    marker_root = committed / "artifacts/live/tw_day_trade_simulation"
    marker_root.mkdir(parents=True)
    _write(marker_root / "service_sync.json", json.loads((committed / "service_sync.json").read_text()))
    _acknowledge_current_journals(marker_root)
    code_root = Path(__file__).resolve().parents[1]
    server = gateway.PublicDashboardServer(
        ("127.0.0.1", 0), repo_root=committed, audience="public",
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
    conn = HTTPConnection("127.0.0.1", server.server_address[1], timeout=5)
    try:
        conn.request("GET", "/tw-day-trade/api/live-snapshot")
        response = conn.getresponse()
        assert response.status == 200
        etag = response.getheader("ETag")
        assert json.loads(response.read())["rows"][0]["symbol"] == "2330"
        conn.request("GET", "/tw-day-trade/api/live-snapshot", headers={"If-None-Match": etag})
        response = conn.getresponse()
        assert response.status == 304
        response.read()
        conn.request("GET", "/tw-day-trade/api/live-snapshot?date=2026-10-27")
        response = conn.getresponse()
        assert response.status == 400
        response.read()
        conn.request("GET", "/tw-day-trade/api/live-events")
        response = conn.getresponse()
        assert response.status == 200
        assert [row["event_kind"] for row in json.loads(response.read())["rows"]] == ["notice", "fill", "order"]
        conn.request("GET", "/tw-day-trade/live-snapshot.js?v=1")
        response = conn.getresponse()
        assert response.status == 200 and b"api/live-snapshot" in response.read()
    finally:
        conn.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
