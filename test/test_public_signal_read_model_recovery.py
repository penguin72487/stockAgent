import hashlib
from contextlib import nullcontext
import gzip
import json
from pathlib import Path
import sqlite3

import pytest

from scripts import benchmark_tw_day_trade_signal_page as owner
from scripts import maintain_public_signal_read_model as model
from stockagent.live import paper_journal
from stockagent.live import tw_day_trade_dashboard as dash


@pytest.fixture
def checked(tmp_path, monkeypatch):
    monkeypatch.setattr(model, "admit", lambda *_args: None)
    ledger = tmp_path / "signals.jsonl"
    days = ("2026-11-26", "2026-11-27")
    ledger.write_bytes(
        b"".join(
            json.dumps({"session_date": d, "market": "m", "symbol": "2330",
                        "signal_id":"original-"+d,"reason":"market","status":"hold","sizing_open_price":100.,
                        "target_weight":.1,"filled_weight":.1,"filled_shares":1000,"requested_shares":1000}).encode()
            + b"\n"
            for d in days
        )
    )
    paper_journal.publish_snapshot(ledger, operation="seed")
    cache = tmp_path / "cache"
    cache.mkdir(mode=0o700)
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    receipt = tmp_path / "proof.json"
    assert owner._verify_or_rebuild_closed_shards(
        ledger, start_date=days[0], end_date=days[1], receipt=receipt
    )
    store = tmp_path / "state" / "views.db"
    proof = json.loads(receipt.read_bytes())
    built = model.publish(ledger, cache, store, proof)
    assert built["days"] == 2 and built["changed"] == 5
    return ledger, cache, store, proof


def test_empty_cache_recovers_without_touching_ledger_and_no_new_writer(
    checked, tmp_path, monkeypatch
):
    ledger, cache, store, proof = checked
    key = model.source_key(ledger)
    assert model.publish(ledger, cache, store, proof)["changed"] == 0
    restored = tmp_path / "empty"
    restored.mkdir(mode=0o700)
    assert model.restore(ledger, restored, store)["restored"] == 5
    assert model.restore(ledger, restored, store)["restored"] == 0
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, str(restored))
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    monkeypatch.setattr(
        dash,
        "_ledger_index_blocks",
        lambda *_a, **_kw: pytest.fail("historical prefix rescanned"),
    )
    index = dash._ledger_session_index(ledger, recorded_at_fallback=False)
    assert set(index.spans) == set(proof["days"])
    for date, row in proof["days"].items():
        found = dash._validated_projected_ledger_session_file(
            ledger,
            index=index,
            session_date=date,
            projected_schema=dash._SIGNAL_PAGE_COLUMN_TYPES,
        )
        assert (
            found.rows == row["rows"]
            and hashlib.sha256(found.body).hexdigest() == row["parquet_sha256"]
        )
    assert model.source_key(ledger) == key


def test_single_day_cold_lookup_does_not_recover_other_days_or_scan_the_journal(checked, tmp_path, monkeypatch):
    ledger, old_cache, store, proof = checked
    days = sorted(proof["days"])
    (ledger.parent / "state.json").write_text(json.dumps({"modes":{"m":{"session_date":days[-1],
        "initial_capital_twd":1000000}}, "enabled_markets":["m"], "simulation_only":True,
        "production_order_possible":False}))
    query = dict(state_dir=ledger.parent, start_date=days[0], end_date=days[0], limit=10)
    oracle = dash.build_dashboard_signal_page(**query)
    assert len(oracle["rows"]) == 1 and oracle["rows"][0]["symbol"] == "2330"
    empty = tmp_path / "one-day"
    empty.mkdir(mode=0o700)
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, str(empty))
    monkeypatch.setenv(model.LOOKUP_STORE_ENV, str(store))
    dash._SIGNAL_PAGE_CACHE.clear()
    dash._LEDGER_SESSION_INDEX_CACHE.clear()
    monkeypatch.setattr(dash, "_ledger_index_blocks", lambda *a, **k:pytest.fail("rescanned immutable history"))
    monkeypatch.setattr(dash, "_materialize_projected_ledger_session_bounded",lambda *a, **k:pytest.fail("rebuilt verified archive"))
    monkeypatch.setattr(dash, "_rows_for_sessions",lambda *a, **k:pytest.fail("rescanned financial JSONL"))
    head = model.source_key(ledger)
    actual = dash.build_dashboard_signal_page(**query)
    assert actual["rows"] == oracle["rows"] and actual["total"] == oracle["total"]
    assert actual["direction_summary"] == oracle["direction_summary"]
    assert model.source_key(ledger) == head
    files = {p.name for p in empty.rglob("*") if p.is_file()}
    if model.signal_read_tmpfs(Path("/dev/shm")):
        assert not any(name.endswith(".parquet") for name in files)
    else:
        assert {days[0]+".json", days[0]+".parquet"} <= files
    assert not any(days[1] in name for name in files)
    # The date index is used in memory, not promoted as a complete all-days restore.
    assert not any(name.startswith("ledger-session-index-") for name in files)


def test_lazy_index_rejects_superseded_head_or_corrupt_blob(checked, tmp_path, monkeypatch):
    ledger, old_cache, store, proof = checked
    empty = tmp_path / "only-index"; empty.mkdir(mode=0o700)
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV, str(empty))
    monkeypatch.setenv(model.LOOKUP_STORE_ENV, str(store))
    assert dash._checkpoint_signal_index(ledger, ledger.stat()).line_count == 2
    paper_journal.append_paper_journal(ledger, b'{"session_date":"2026-11-30","market":"m","symbol":"NEW"}\n')
    assert dash._checkpoint_signal_index(ledger, ledger.stat()) is None
    with sqlite3.connect(store) as db:
        db.execute("UPDATE member SET body=? WHERE name LIKE 'ledger-%'",(b"bad",))
    name=dash._persistent_ledger_index_path(ledger,recorded_at_fallback=False).name
    assert model.lookup_signal_members(ledger,(name,),limits=(8<<20,),store=store) is None


@pytest.mark.parametrize("missing_receipt",[False,True])
def test_legacy_complete_spans_do_not_require_a_global_count(checked,tmp_path,monkeypatch,missing_receipt):
    ledger,_,store,proof=checked
    dest=tmp_path/"empty-legacy";dest.mkdir(mode=0o700)
    monkeypatch.setenv(dash._LEDGER_SESSION_INDEX_CACHE_ENV,str(dest))
    monkeypatch.setenv(model.LOOKUP_STORE_ENV,str(store))
    name=dash._persistent_ledger_index_path(ledger,recorded_at_fallback=False).name
    with sqlite3.connect(store) as db:
        header=json.loads(db.execute("SELECT body FROM head WHERE id=1").fetchone()[0])
        index=json.loads(db.execute("SELECT body FROM member WHERE name=?",(name,)).fetchone()[0])
        index.pop("line_count")
        original_format=json.dumps(index,separators=(",",":")).encode()
        digest=hashlib.sha256(original_format).hexdigest()
        db.execute("UPDATE member SET digest=?,body=? WHERE name=?",(digest,original_format,name))
        header[2][name]=digest
        if missing_receipt:
            k=next(n for n in header[2] if n.endswith("/2026-11-26.json"))
            header[2].pop(k)
        db.execute("UPDATE head SET body=? WHERE id=1",(json.dumps(header).encode(),))
    recovered=dash._checkpoint_signal_index(ledger,ledger.stat())
    assert recovered is not None and sorted(recovered.spans)==sorted(proof["days"])
    assert recovered.line_count==(None if missing_receipt else 2)


def test_regular_filesystems_do_not_claim_ram(tmp_path):
    assert not model.signal_read_tmpfs(tmp_path)


@pytest.mark.parametrize("fault", ["source", "lineage", "span", "malformed", "corrupt", "not_private"])
def test_lazy_day_is_never_published_without_source_and_member_proof(checked, tmp_path, fault):
    ledger, old_cache, store, proof = checked
    empty = tmp_path / "target"; empty.mkdir(mode=0o700)
    name = "2026-11-26"
    index=dash._ledger_session_index(ledger,recorded_at_fallback=False)
    folder=dash._detail_session_projection_root(ledger,dash._SIGNAL_PAGE_COLUMN_TYPES).name
    key=model.source_key(ledger)
    if fault == "corrupt":
        with sqlite3.connect(store) as db:
            db.execute("UPDATE member SET body=? WHERE name LIKE ?",(b"bad","%/"+name+".parquet"))
    if fault == "not_private": empty.chmod(0o755)
    result=model.restore_one_signal_day(ledger,empty,folder,name if fault!="malformed" else "../date",
        generation=key[1],head=key[2] if fault!="source" else "a"*64,
        lineage=index.lineage if fault!="lineage" else "b"*32,
        spans=index.spans[name] if fault!="span" else [[0,1]],maximum_bytes=32<<20,store=store)
    assert not result and not list(empty.rglob("*.parquet"))


def test_stale_head_is_not_an_opening_scope(checked, tmp_path):
    ledger, _, store, _ = checked
    paper_journal.append_paper_journal(ledger, b'{"session_date":"2026-11-30"}\n')
    empty = tmp_path / "empty"
    empty.mkdir(mode=0o700)
    assert model.restore(ledger, empty, store) == {
        "status": "source_changed",
        "restored": 0,
    }
    assert not list(empty.iterdir())


def test_damaged_blobs_do_not_publish_the_date_index(checked, tmp_path):
    ledger, _, store, _ = checked
    with sqlite3.connect(store) as db:
        db.execute(
            "UPDATE member SET body=? WHERE name LIKE '%.parquet'", (b"bad-body",)
        )
    empty = tmp_path / "empty"
    empty.mkdir(mode=0o700)
    with pytest.raises(OSError, match="damaged"):
        model.restore(ledger, empty, store)
    assert not list(empty.glob("ledger-*"))


def test_non_cache_paths_rejected(tmp_path):
    with pytest.raises(ValueError):
        model._regular(tmp_path, "../signals.jsonl")
    (tmp_path / ("detail-session-projection-v2-" + "0" * 64)).symlink_to(
        tmp_path.parent, target_is_directory=True
    )
    with pytest.raises(ValueError):
        model._regular(
            tmp_path, "detail-session-projection-v2-" + "0" * 64 + "/2026-11-26.json"
        )


@pytest.mark.parametrize("reasons,allowed", [
    (["physical_backing_headroom_unconfirmed", None], True),
    (["physical_backing_headroom_unconfirmed"]*2, False),
    (["physical_backing_reserve"], False),
])
def test_capacity_unknown_remeasures_but_never_admits_without_real_space(tmp_path, monkeypatch, reasons, allowed):
    from types import SimpleNamespace
    from stockagent.data_sync import cache_capacity
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    seen=[]
    def check(path, required):
        reason = reasons[len(seen)]
        seen.append((path, required))
        if reason: raise CapacityDeferred(reason)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", check)
    monkeypatch.setattr(model.shutil, "disk_usage", lambda _p: SimpleNamespace(free=100 << 30))
    monkeypatch.setattr(model.time, "sleep", lambda _s: None)
    if allowed:
        model.admit(tmp_path, 123)
    else:
        with pytest.raises(CapacityDeferred):
            model.admit(tmp_path, 123)
    assert len(seen) == len(reasons) and len(set(seen)) == 1


def test_canonical_owner_heals_a_same_size_corrupt_blob_on_next_cycle(
    checked, tmp_path
):
    ledger, cache, store, proof = checked
    with sqlite3.connect(store) as db:
        name, body = db.execute(
            "SELECT name,body FROM member WHERE name LIKE '%.parquet' LIMIT 1"
        ).fetchone()
        db.execute(
            "UPDATE member SET body=? WHERE name=?",
            (bytes([body[0] ^ 1]) + body[1:], name),
        )
    dest = tmp_path / "private"
    dest.mkdir(mode=0o700)
    with pytest.raises(OSError, match="damaged"):
        model.restore(ledger, dest, store)
    assert model.publish(ledger, cache, store, proof)["changed"] == 1
    assert model.restore(ledger, dest, store)["status"] == "restored"
    assert (dest / name).read_bytes() == (cache / name).read_bytes()


def test_recovery_unit_cannot_delay_or_restart_the_trading_engine():
    root = Path(__file__).resolve().parents[1]
    unit = (
        root / "deploy/systemd/stockagent-public-signal-read-recovery.service.in"
    ).read_text()
    lines = [s for s in unit.splitlines() if s and not s.startswith("#")]
    assert "WantedBy=stockagent-public-dashboards.service" in lines
    assert not any(s.startswith("Before=") or "simulation.service" in s for s in lines)


def test_status_sources_have_their_own_full_prefix_fences(
    checked, tmp_path, monkeypatch
):
    ledger, cache, store, proof = checked
    marks = ledger.with_name("marks.jsonl")
    marks.write_bytes(b'{"session_date":"2026-11-26"}\n')
    index = dash._ledger_session_index(marks, recorded_at_fallback=True)
    assert index.prefix_sha256 == hashlib.sha256(marks.read_bytes()).hexdigest()
    saved = dash._persistent_ledger_index_path(marks, recorded_at_fallback=True).name
    assert model.publish(ledger, cache, store, proof)["changed"] == 1
    fresh = tmp_path / "fresh"
    fresh.mkdir(mode=0o700)
    assert (
        model.restore(ledger, fresh, store)["restored"] == 6
        and (fresh / saved).exists()
    )
    # An unchanged signal head does not certify changed marks.
    marks.write_bytes(b'{"session_date":"2026-11-27"}\n')
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    assert model.restore(ledger, other, store)["restored"] == 5
    assert not (other / saved).exists()


def test_annual_curve_comes_from_an_independent_reader_and_skips_changed_marks_or_roster(
    checked, tmp_path, monkeypatch,
):
    from stockagent.live import tw_day_trade_service_sync as sync
    ledger, cache, store, proof = checked
    state = {"product":"tw_day_trade", "enabled_markets":["tw_day_trade_a"]}
    monkeypatch.setattr(sync, "committed_paper_history_read_guard", lambda _root: nullcontext(state))
    marks = ledger.with_name("marks.jsonl")
    def mark(minute, equity):
        return json.dumps(dict(market=state["enabled_markets"][0], session_date="2026-11-27",
            minute=f"2026-11-27T09:0{minute}:00+08:00", initial_capital_twd=10_000_000,
            total_equity_twd=equity, open_position_count=0))+"\n"
    marks.write_text(mark(1, 10_000_000)+mark(2, 10_100_000))
    query = dict(state_dir=ledger.parent, range_key="all", resolution="1m", history_encoding="minute_columns_v2",
                 use_memory_cache=False, _committed_history_state=state)
    snapshot = dash.build_dashboard_history_snapshot(**query)
    assert snapshot["returned_points"] == 2
    path = dash._persistent_history_projection_path(ledger.parent, history_encoding="minute_columns_v2")
    assert model.publish(ledger, cache, store, proof)["annual_curve"] == "verified"
    with monkeypatch.context() as patch:
        patch.setattr(dash, "build_dashboard_history_snapshot", lambda **kw: pytest.fail("unchanged curve recomputed"))
        assert model.publish(ledger, cache, store, proof)["changed"] == 0
    restored=tmp_path/"restored"; restored.mkdir(mode=0o700)
    assert model.restore(ledger,restored,store)["curve_restored"] == 1
    assert (restored/path.name).read_bytes() == path.read_bytes()
    # A structurally valid, re-encoded lie must not pass the independent oracle.
    memo=path.read_bytes(); env=json.loads(gzip.decompress(memo))
    env["snapshot"]["minute_series"][0]["return_pct"][0] = 42
    path.write_bytes(gzip.compress(json.dumps(env).encode()))
    with pytest.raises(ValueError,match="differs from committed"):
        model.publish(ledger,cache,store,proof)
    path.write_bytes(memo)
    state["enabled_markets"].append("tw_day_trade_b")
    other=tmp_path/"new-roster"; other.mkdir(mode=0o700)
    assert model.restore(ledger,other,store)["curve_restored"] == 0
    assert not (other/path.name).exists()
    state["enabled_markets"].pop()
    marks.write_text(mark(1, 10_000_000)+mark(2, 10_200_000))
    other=tmp_path/"changed-marks"; other.mkdir(mode=0o700)
    assert model.restore(ledger,other,store)["curve_restored"] == 0
    assert not (other/path.name).exists()


def test_locator_recovery_verifies_each_archive_and_rejects_a_later_carry(checked,tmp_path):
    ledger, cache, store, proof = checked
    def archive(day, shares):
        path=ledger.parent/"position_history"/day/"m.json"
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps({"session_date":day,"positions":[{"position_id":"carry","market":"m",
            "symbol":"2330","name":"demo","signed_shares":shares,"target_weight":0.25}]}))
    archive("2026-11-26", 1000)
    ix=dash._position_history_index(ledger.parent)
    assert ix.entries[0].signed_shares == 1000
    path=dash._persistent_position_history_index_path(ledger.parent)
    assert model.publish(ledger,cache,store,proof)["position_archives"] == 1
    dest=tmp_path/"ok"; dest.mkdir(mode=0o700)
    assert model.restore(ledger,dest,store)["position_index_restored"]==1
    source=path.read_bytes(); payload=json.loads(gzip.decompress(source))
    payload["per_source_entries"][0][0][7] = 9000
    path.write_bytes(gzip.compress(json.dumps(payload).encode()))
    with pytest.raises(ValueError,match="locator differs"):
        model.publish(ledger,cache,store,proof)
    path.write_bytes(source)
    archive("2026-11-27", 0)
    changed=tmp_path/"other-archive";changed.mkdir(mode=0o700)
    assert model.restore(ledger,changed,store)["position_index_restored"]==0
    assert not (changed/path.name).exists()


def test_historical_order_shard_requires_its_own_head_not_the_signal_head(checked,tmp_path):
    ledger,cache,store,proof=checked
    orders=ledger.with_name("orders.jsonl")
    day="2026-11-27"
    row=dict(session_date=day, market="m", symbol="2330", order_id="one", quantity=1000)
    orders.write_text(json.dumps(row)+"\n")
    paper_journal.publish_snapshot(orders,operation="seed")
    dash.maintain_event_session_index(orders)
    idx=dash._ledger_session_index(orders,recorded_at_fallback=False)
    frame=dash._projected_ledger_session_frame(orders,index=idx,session_date=day,projected_schema=dash._EVENT_PAGE_COLUMN_TYPES)
    assert frame.height == 1
    # Two independently built valid indexes can use different lineage IDs.
    from dataclasses import replace
    from unittest.mock import patch
    with patch.object(dash,"_event_catalog_seed",return_value=replace(idx,lineage="f"*32)):
        assert model.publish(ledger,cache,store,proof)["closed_event_files"] == 3
    folder=dash._detail_session_projection_root(orders,dash._EVENT_PAGE_COLUMN_TYPES)
    dest=tmp_path/"fresh-events"; dest.mkdir(mode=0o700)
    model.restore(ledger,dest,store)
    assert (dest/folder.name/(day+".parquet")).read_bytes() == (folder/(day+".parquet")).read_bytes()
    paper_journal.append_paper_journal(orders,(json.dumps(dict(row,order_id="two"))+"\n").encode())
    changed=tmp_path/"new-events"; changed.mkdir(mode=0o700)
    assert model.restore(ledger,changed,store)["restored"] > 0
    assert not (changed/folder.name).exists()
