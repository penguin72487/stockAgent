from __future__ import annotations

from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3

import polars as pl
import pytest

from stockagent.live import tick_inventory as ticks


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def test_finlab_counts_nonempty_days_once_across_symbols_and_ignores_pending(tmp_path):
    path = tmp_path / "data_finlab/intraday/market_index.sqlite3"
    path.parent.mkdir(parents=True)
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE partitions(kind,symbol,trade_date,status,rows,parquet_bytes)")
        conn.executemany("INSERT INTO partitions VALUES (?,?,?,?,?,?)", [
            ("tw_tick", "2330", "2026-05-15", "downloaded_unverified_for_pit", 3, 100),
            ("tw_tick", "2317", "2026-05-15", "downloaded_unverified_for_pit", 2, 80),
            ("tw_tick", "2330", "2026-05-18", "downloaded_unverified_for_pit", 4, 110),
            ("tw_tick", "2330", "2026-10-26", "partition_not_ready", 0, 0),
            ("tw_minute", "2330", "2020-01-01", "downloaded_unverified_for_pit", 99, 500),
        ])
    row = ticks._finlab(tmp_path, ticks._Sources({}))
    assert (row["count"], row["days"], row["symbols"], row["partitions"]) == (9, 2, 2, 3)
    assert (row["first"], row["last"]) == ("2026-05-15", "2026-05-18")
    assert row["statistics_state"] == "receipt_index"


def test_checkpointed_readonly_database_fallback_never_ignores_wal_or_mutation(tmp_path, monkeypatch):
    path = tmp_path / "index.sqlite3"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE sample(value)")
        conn.execute("INSERT INTO sample VALUES (7)")
    connect = sqlite3.connect
    calls = []
    mutate = [False]
    def sandbox_connect(database, **kwargs):
        calls.append(database)
        if "immutable=1" not in database:
            raise sqlite3.OperationalError("unable to open database file")
        if mutate[0]:
            with connect(path) as writer:
                writer.execute("INSERT INTO sample VALUES (9)")
        return connect(database, **kwargs)
    monkeypatch.setattr(ticks.sqlite3, "connect", sandbox_connect)
    assert ticks._database(path, "SELECT value FROM sample") == [(7,)]
    assert len(calls) == 2
    assert not path.with_name(path.name + "-shm").exists()
    wal = path.with_name(path.name + "-wal")
    wal.write_bytes(b"active WAL must never be ignored")
    with pytest.raises(sqlite3.OperationalError, match="unable to open"):
        ticks._database(path, "SELECT value FROM sample")
    wal.unlink()
    mutate[0] = True
    with pytest.raises(sqlite3.OperationalError, match="metadata changed"):
        ticks._database(path, "SELECT value FROM sample")


def test_finmind_keeps_providers_and_event_dates_separate_and_empty_is_not_data(tmp_path):
    path = tmp_path / "data_finmind/complement/queue.sqlite3"
    path.parent.mkdir(parents=True)
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE tasks(dataset,partition,state,rows,first_data_date,last_data_date,bytes)")
        conn.executemany("INSERT INTO tasks VALUES (?,?,?,?,?,?,?)", [
            ("TaiwanFuturesTick", "2011-01-03", "complete", 5, "2011-01-03", "2011-01-03", 100),
            ("TaiwanFuturesTick", "2011-01-04", "complete", 7, "2011-01-04", "2011-01-04", 200),
            ("TaiwanFuturesTick", "2026-10-23", "empty", 0, None, None, 0),
            ("TaiwanFuturesTick", "2026-10-24", "failed", 99, "2026-10-24", "2026-10-24", 900),
            ("TaiwanFutOptTickInfo", "catalog", "complete", 10000, "2000-01-01", "2026-10-24", 999),
        ])
    rows = {row["id"]: row for row in ticks._finmind(tmp_path, ticks._Sources({}))}
    assert len(rows) == 4
    row = rows["finmind:TaiwanFuturesTick"]
    assert (row["count"], row["days"], row["first"], row["last"]) == (12, 2, "2011-01-03", "2011-01-04")
    assert "事件日期" in row["date_basis"]
    assert row["symbols"] is None
    assert rows["finmind:TaiwanStockPriceTick"]["count"] == 0
    missing = ticks._finmind(tmp_path / "missing", ticks._Sources({}))[0]
    assert missing["count"] is None and missing["days"] is None


def test_footer_inventory_retains_old_partitions_outside_rolling_manifest_and_reports_corruption(tmp_path):
    root = tmp_path / "data_tw_index_derivatives_ticks/tx"
    for day in ("2026-06-25", "2026-10-22"):
        path = root / f"trading_date={day}/transactions.parquet"
        path.parent.mkdir(parents=True)
        pl.DataFrame({"event_ts": [datetime.fromisoformat(day + "T09:00:01")], "price": [1]}).write_parquet(path)
    write_json(root / "manifest.json", {"partitions": [{"date": "2026-10-22", "rows": 1}]})
    cache = ticks._Sources({})
    row = ticks._official(tmp_path, cache)[0]
    assert (row["count"], row["days"], row["first"], row["last"]) == (2, 2, "2026-06-25", "2026-10-22")
    assert row["first_event"].startswith("2026-06-25")
    bad = root / "trading_date=2026-10-23/transactions.parquet"
    bad.parent.mkdir(parents=True)
    bad.write_bytes(b"corrupt")
    row = ticks._official(tmp_path, ticks._Sources({}))[0]
    assert row["count"] is None and row["known_count"] == 2
    assert row["days"] is None and row["statistics_state"] == "partial"


def test_continuous_dates_use_nonempty_directories_not_requested_range(tmp_path):
    root = tmp_path / "data_tw_futures/shioaji_history/JWFR2"
    write_json(root / "manifest.json", {
        "dataset": "shioaji_continuous_futures_historical_ticks_v1", "rows": 12,
        "complete_trading_dates": 2, "history_start": "2020-03-02", "history_end": "2026-10-23",
    })
    for day in ("2020-03-25", "2026-09-14"):
        (root / "ticks" / f"trading_date={day}").mkdir(parents=True)
    summary, contracts = ticks._continuous(tmp_path, ticks._Sources({}))
    assert len(contracts) == 1
    assert (summary["days"], summary["first"], summary["last"]) == (2, "2020-03-25", "2026-09-14")
    (root / "ticks/trading_date=2026-09-15").mkdir()
    _, contracts = ticks._continuous(tmp_path, ticks._Sources({}))
    assert contracts[0]["days"] is None and contracts[0]["statistics_state"] == "partial"


def test_capture_session_mirrors_zero_future_and_book_grains_are_distinct(tmp_path):
    root = tmp_path / "data_tw_index_derivatives_ticks/shioaji_fop_captures/manifests"
    base = {"capture_id": "original", "worker_index": 0, "tick_rows_written": 5,
            "book_rows_written": 8, "book_1s_rows_written": 3, "dropped_events": 0}
    write_json(root / "trade_date=2026-10-22/session=day/worker=0.json", base)
    write_json(root / "trade_date=2026-10-22/worker=0.json", {**base, "tick_rows_written": 999})
    write_json(root / "trade_date=2026-10-26/session=night/worker=0.json", {
        **base, "capture_id": "future", "tick_rows_written": 0, "book_rows_written": 0, "book_1s_rows_written": 0,
    })
    rows = ticks._captures(tmp_path, "data_tw_index_derivatives_ticks/shioaji_fop_captures",
                           "期權自行錄製", "taiwan_derivatives", ticks._Sources({}))
    assert [(r["kind"], r["count"], r["days"]) for r in rows] == [
        ("trade", 5, 1), ("book", 8, 1), ("book_snapshot", 3, 1)]
    assert all(r["last"] == "2026-10-22" for r in rows)
    (root / "trade_date=2026-10-27/worker=0.json").parent.mkdir()
    (root / "trade_date=2026-10-27/worker=0.json").write_text("[]")
    rows = ticks._captures(tmp_path, "data_tw_index_derivatives_ticks/shioaji_fop_captures",
                           "期權自行錄製", "taiwan_derivatives", ticks._Sources({}))
    assert rows[0]["count"] is None and rows[0]["known_count"] == 5


def test_index_ticks_are_quotes_rather_than_executions(tmp_path):
    write_json(tmp_path / "data_tw_shioaji_history/summary.json", {"by_collection": {
        "indices": {"tick_rows": 9, "tick_data_days": 2, "tick_first_data_date": "2026-10-21",
                    "tick_last_data_date": "2026-10-22", "tick_symbols_with_data": 1}}})
    row = next(row for row in ticks._historical(tmp_path, ticks._Sources({}))
               if row["id"] == "shioaji-history:indices")
    assert row["kind"] == "index" and "非成交" in row["kind_label"]
    assert row["count"] == 9 and row["days"] == 2


def test_source_cache_reuses_identity_but_invalidates_wal_and_rejects_bad_metadata(tmp_path):
    path, wal = tmp_path / "index", tmp_path / "index-wal"
    path.write_bytes(b"index")
    first = ticks._Sources({})
    assert first.read("db", [path, wal], lambda: 12) == 12
    second = ticks._Sources({"version": ticks.VERSION, "sources": first.current})
    def forbidden():
        raise AssertionError("unchanged source must not be read again")
    assert second.read("db", [path, wal], forbidden) == 12
    wal.write_bytes(b"new transaction")
    assert second.read("db", [path, wal], lambda: 15) == 15
    broken = ticks._Sources({"version": ticks.VERSION, "sources": []})
    assert broken.read("broken", [path], lambda: ticks._json(path)) is None
    assert broken.errors == 1


def test_unindexed_capture_pieces_include_old_capture_and_missing_manifest_dates_without_double_counting(tmp_path):
    relative = "data_tw_microstructure/captures"
    root = tmp_path / relative
    write_json(root / "manifests/trade_date=2026-07-20/worker=0.json", {
        "capture_id": "current", "worker_index": 0, "tick_rows_written": 5,
        "book_rows_written": 0, "book_1s_rows_written": 0, "dropped_events": 0})
    def piece(day, capture, rows):
        path = root / f"ticks/trade_date={day}/hour=09/capture={capture}-worker=0-part=1-100.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"price": list(range(rows))}).write_parquet(path)
    piece("2026-07-20", "current", 5)
    piece("2026-07-20", "old", 3)
    piece("2026-07-23", "interrupted", 7)
    first = ticks._Sources({})
    rows = ticks._captures(tmp_path, relative, "台股自行錄製", "taiwan_equity", first)
    assert rows[0]["count"] == 5
    extra = next(row for row in rows if row["statistics_state"] == "unattributed_footers")
    assert extra["count"] == 10 and extra["days"] == 2 and extra["partitions"] == 2
    assert extra["last"] == "2026-07-23"
    second = ticks._Sources({"version": ticks.VERSION, "sources": first.current})
    again = ticks._captures(tmp_path, relative, "台股自行錄製", "taiwan_equity", second)
    assert again == rows and second.hits >= 3 and second.footer_reads == 0


def test_spent_budget_keeps_pending_only_for_same_capture_and_directory(tmp_path, monkeypatch):
    import stockagent.live.data_monitor_inventory as footer

    hour = tmp_path / "ticks/trade_date=2026-07-23/hour=09"
    hour.mkdir(parents=True)
    (hour / "capture=old-worker=0-part=1-100.parquet").write_bytes(b"fixture")
    scan, opened = ticks.os.scandir, []

    def track(path):
        if isinstance(path, Path) and path == hour:
            opened.append(path)
        return scan(path)

    monkeypatch.setattr(ticks.os, "scandir", track)
    monkeypatch.setattr(footer, "parquet_footer_count", lambda path: 1)

    def audit(last, owners, expired=True):
        cache = ticks._Sources(last, audit_seconds=1)
        cache.audit_deadline = ticks.time.monotonic() + (-30 if expired else 30)
        rows = ticks._unindexed_capture_parts(tmp_path, "captures", "ticks", "taiwan_equity", owners, cache)
        assert not cache.errors
        assert bool(cache.audit_pending) == expired
        return {"version": ticks.VERSION, "sources": cache.current}, rows

    first, original = audit({}, {})
    assert len(opened) == 1
    second, deferred = audit(first, {})
    assert len(opened) == 1 and deferred == original
    owners = {1: (None, {"worker_index": 1, "capture_id": "other"})}
    third, _ = audit(second, owners)
    assert len(opened) == 2
    (hour / "capture=old-worker=0-part=2-100.parquet").write_bytes(b"new")
    stamp = hour.stat().st_mtime_ns + 2_000_000_000
    ticks.os.utime(hour, ns=(stamp, stamp))
    fourth, _ = audit(third, owners)
    assert len(opened) == 3
    _, resumed = audit(fourth, owners, expired=False)
    assert len(opened) == 4 and resumed[-1]["count"] == 2


def test_cold_footer_audit_resumes_within_budget_and_compacts_finished_hours(tmp_path, monkeypatch):
    import stockagent.live.data_monitor_inventory as footer

    relative = "data_tw_microstructure/captures"
    hour = tmp_path / relative / "ticks/trade_date=2026-07-23/hour=09"
    hour.mkdir(parents=True)
    for index in range(3):
        (hour / f"capture=old-worker=0-part={index}-100.parquet").write_bytes(b"fixture")
    clock = [0.]
    monkeypatch.setattr(ticks.time, "monotonic", lambda: clock[0])
    def slow_footer(path):
        clock[0] += .6
        return 1
    monkeypatch.setattr(footer, "parquet_footer_count", slow_footer)
    previous = {}
    seen = []
    for _ in range(4):
        cache = ticks._Sources(previous, audit_seconds=.5)
        rows = ticks._captures(tmp_path, relative, "台股自行錄製", "taiwan_equity", cache)
        extra = rows[-1]
        seen.append(extra["known_count"])
        assert cache.footer_reads <= 1
        previous = {"version": ticks.VERSION, "sources": cache.current}
    assert seen == [1, 2, 3, 3]
    assert extra["count"] == 3 and extra["days"] == 1
    assert cache.audit_pending == 0
    assert all("members" not in str(value["value"]) for value in cache.current.values())


def test_summary_and_pages_keep_filter_intersection_null_and_generation(tmp_path):
    payload, _ = ticks.build_tick_inventory(tmp_path, now=datetime(2026, 10, 25, tzinfo=UTC))
    assert payload["collection"]["provider_calls"] == 0
    assert "datasets" not in ticks.tick_summary(payload)
    assert ticks.tick_page({})["state"] == "waiting_snapshot"
    page = ticks.tick_page(payload, provider="FinMind", market="taiwan_derivatives", kind="trade", search="Futures", limit=1)
    assert page["matching_total"] == 2 and page["has_more"]
    assert page["rows"][0]["count"] is None
    assert page["revision"] == payload["revision"]
    assert all("signature" not in str(row) for row in payload["groups"])
    with pytest.raises(ValueError):
        ticks.tick_page(payload, limit=101)


def test_extended_footer_audit_uses_spawn_with_exact_counts_and_releases_workers(tmp_path):
    paths = [tmp_path / "valid.parquet", tmp_path / "broken.parquet"]
    pl.DataFrame({"price": [2, 3, 4]}).write_parquet(paths[0])
    paths[1].write_bytes(b"broken")
    cache = ticks._Sources({}, audit_seconds=10)
    try:
        assert cache.footer_counts(paths) == [3, None]
        assert cache.footer_pool._mp_context.get_start_method() == "spawn"
    finally:
        cache.close()
    assert not cache.footer_pool._processes


def test_date_projection_avoids_quote_price_key_and_migrates_cached_rows():
    row = {"id": "example", "provider": "FinMind", "market_category": "taiwan_equity",
           "kind": "trade", "first": "2018-12-07", "last": "2026-10-06"}
    payload = {"version": ticks.VERSION, "groups": [row], "datasets": [row]}
    for projected in (ticks.tick_summary(payload)["groups"][0], ticks.tick_page(payload)["rows"][0]):
        assert projected["earliest_date"] == "2018-12-07"
        assert projected["latest_date"] == "2026-10-06"
        assert "first" not in projected and "last" not in projected


def test_tick_only_audit_reuses_owner_cache_without_rebuilding_other_monitors(tmp_path, monkeypatch, capsys):
    from scripts import snapshot_data_refresh_services as producer
    from types import SimpleNamespace
    output = tmp_path / "monitor/public_status.json"
    args = SimpleNamespace(output=tmp_path / "services.json", public_status_output=output,
                           feature_inventory_output=tmp_path / "features.json", tick_audit_seconds=.1,
                           tick_audit_only=True)
    monkeypatch.setattr(producer, "parse_args", lambda: args)
    monkeypatch.setattr(producer, "REPO_ROOT", tmp_path)
    def forbidden(**kwargs):
        raise AssertionError("Tick-only audit cannot rebuild unrelated status or features")
    monkeypatch.setattr(producer, "_refresh_service_states", forbidden)
    assert producer.main() == 1  # Missing databases stay explicit errors.
    result = json.loads(capsys.readouterr().out)
    assert result["tick_audit"]["provider_calls"] == 0
    assert output.with_name("tick_inventory_cache.json").is_file()
    assert not output.exists() and not args.output.exists() and not args.feature_inventory_output.exists()


@pytest.mark.parametrize("native", [True, False])
def test_catalog_transaction_preserves_unknown_fields_and_exact_numbers(tmp_path, monkeypatch, native):
    import struct
    from scripts import snapshot_data_refresh_services as producer
    output = tmp_path / "public_status.json"
    cache = output.with_name("bar_inventory_cache.json")
    previous = {"version": 1, "cycle": 3, "extension": {
        "large": 2**128, "signed_zero": -0.0, "small": 5e-324,
        "text": "台灣𝄞", "null": None, "flag": True,
    }}
    cache.write_text(json.dumps(previous), encoding="utf-8")
    if not native:
        monkeypatch.setattr(producer.private_json, "_native", None)
    def build(root, *, previous, now, audit_seconds):
        assert previous["extension"]["large"] == 2**128
        assert type(previous["extension"]["large"]) is int
        assert struct.pack("!d", previous["extension"]["signed_zero"]) == struct.pack("!d", -0.0)
        assert struct.pack("!d", previous["extension"]["small"]) == struct.pack("!d", 5e-324)
        current = {**previous, "cycle": previous["cycle"] + 1}
        return {"revision": "original-builder"}, current
    result = producer._catalog_snapshot(output, name="bar", builder=build,
        observed=datetime.now(UTC), audit_seconds=2.)
    assert result == {"revision": "original-builder"}
    expected = {**previous, "cycle": 4}
    assert cache.read_text() == json.dumps(expected, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"


def test_bar_catalog_failed_encoding_preserves_previous_cache(tmp_path, monkeypatch):
    from scripts import snapshot_data_refresh_services as producer
    output = tmp_path / "public_status.json"
    cache = output.with_name("bar_inventory_cache.json")
    original = b'{"cycle":3,"version":1}\n'
    cache.write_bytes(original)
    def build(root, *, previous, now, audit_seconds):
        return {}, {**previous, "cycle": 4}
    def fail(_value):
        raise ValueError("encoding failed")
    monkeypatch.setattr(producer.private_json, "compact_sorted_bytes", fail)
    with pytest.raises(ValueError, match="encoding failed"):
        producer._catalog_snapshot(output, name="bar", builder=build,
                                   observed=datetime.now(UTC), audit_seconds=2.)
    assert cache.read_bytes() == original
    assert not list(tmp_path.glob("bar_inventory_cache.json.tmp.*"))


@pytest.mark.parametrize("raw", [b"{broken", b"null", b"[]"])
def test_catalog_transaction_keeps_legacy_unreadable_cache_rebuild(tmp_path, raw):
    from scripts import snapshot_data_refresh_services as producer
    output = tmp_path / "public_status.json"
    output.with_name("bar_inventory_cache.json").write_bytes(raw)
    def build(root, *, previous, now, audit_seconds):
        assert previous == {}
        return {"rebuilt": True}, {"version": 1}
    assert producer._catalog_snapshot(output, name="bar", builder=build,
        observed=datetime.now(UTC), audit_seconds=2.) == {"rebuilt": True}
def test_rolled_back_minute_provider_does_not_ack_shared_date_history():
    from scripts import snapshot_data_refresh_services as producer

    assert producer._bar_dates_committed({'collection': {}})
    inventory = {'collection': {'finmind_events': {
        'complement': {'state': 'unavailable'},
        'sponsor': {'state': 'incremental'},
    }}}
    assert not producer._bar_dates_committed(inventory)
    inventory['collection']['finmind_events']['complement'] = {'state': 'incremental'}
    assert producer._bar_dates_committed(inventory)


def test_status_can_refresh_during_observer_enrollment_without_certifying_old_minutes():
    from types import SimpleNamespace
    from scripts import snapshot_data_refresh_services as producer

    original_time = "2026-11-28T07:16:52+00:00"
    catalog = {"observed_at_utc": original_time, "revision": "previous", "collection": {
        "source_errors": 0, "finmind_events": {owner: {"state": "incremental"}
                                            for owner in ("sponsor", "complement")},
    }}
    held = producer._bar_publication_evidence(catalog, None, retained_state="retained_observer_unavailable")
    assert held["catalog_observed_at_utc"] == original_time and not held["fresh"]
    assert held["source_sequence"] is None
    frame = SimpleNamespace(head={"epoch": "event_actor", "sequence": 19, "observed_at_ns": 15})
    confirmed = producer._bar_publication_evidence(catalog, frame)
    assert confirmed["fresh"] and confirmed["source_sequence"] == 19
    catalog["collection"]["source_errors"] = 1
    assert producer._bar_publication_evidence(catalog, frame)["state"] == "partial_source"


def _capture_audit(root, previous, records, deadline=None):
    cache = ticks._Sources(json.loads(json.dumps(previous)))
    cache.audit_deadline = ticks.time.monotonic() + 30 if deadline is None else deadline
    rows = ticks._unindexed_capture_parts(root, "sample", "ticks", "taiwan_equity", records, cache)
    return rows, {"version": ticks.VERSION, "sources": cache.current}, cache


def test_capture_index_late_receipts_only_reopen_matching_pair_and_directory(tmp_path):
    def part(day, worker, rows):
        folder = tmp_path / f"ticks/trade_date={day}/hour=09"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"capture=shared-worker={worker}-part=1-123.parquet"
        pl.DataFrame({"v": list(range(rows))}).write_parquet(path)
        return path
    first = part("2026-06-10", 0, 3)
    second = part("2026-06-11", 1, 7)
    part("2026-06-12", 0, 13)
    previous = {}
    for capture, worker, count, reads in [
        ("other", 0, 23, 3), ("other", 1, 23, 0), ("shared", 0, 7, 0),
        ("shared", 1, 16, 2), (None, None, 23, 1),
    ]:
        records = {1: ("2026-06-21", {"capture_id": capture, "worker_index": worker})} if capture else {}
        rows, previous, cache = _capture_audit(tmp_path, previous, records)
        assert not cache.errors and cache.footer_reads == reads
        assert rows == _capture_audit(tmp_path, {}, records)[0]
        assert rows[0]["count"] == count
    first.replace(first.with_name("renamed.parquet"))
    pl.DataFrame({"v": [1, 2]}).write_parquet(first)
    rows, previous, cache = _capture_audit(tmp_path, previous, {})
    assert (cache.footer_reads, rows[0]["count"]) == (2, 25)
    second.unlink()
    rows, previous, cache = _capture_audit(tmp_path, previous, {})
    assert (cache.footer_reads, rows[0]["count"]) == (0, 18)
    assert all("members" not in item["value"] for item in previous["sources"].values())


def test_capture_index_legacy_windows_are_half_open_worker_scoped_and_use_file_stamps(tmp_path):
    for i, (worker, stamp) in enumerate([(0, 999999999), (0, 1000000000), (0, 1999999999),
                                          (0, 2000000000), (1, 1000000000)]):
        hour = tmp_path / f"book_events/trade_date=2026-03-11/hour={i:02d}"
        hour.mkdir(parents=True)
        pl.DataFrame({"v": [i]}).write_parquet(hour / f"worker={worker}-part=0-{stamp}.parquet")
    state = {}
    for worker, second, expected, reads in [
        (0, 8, 5, 5), (0, 7, 5, 0), (0, 1, 3, 0),
        (1, 1, 4, 2), (0, 2, 4, 1), (None, None, 5, 1),
    ]:
        clock = f"1970-01-01T00:00:0{second}+00:00"
        owners = {1: (None, {"worker_index": worker, "started_at_utc": clock,
                             "finished_at_utc": clock})} if worker is not None else {}
        rows, state, cache = _capture_audit(tmp_path, state, owners)
        assert rows == _capture_audit(tmp_path, {}, owners)[0]
        assert (rows[0]["count"], cache.footer_reads, cache.errors) == (expected, reads, 0)


def test_pending_capture_reclassifies_already_counted_members_before_resuming(tmp_path, monkeypatch):
    from stockagent.live import data_monitor_inventory as footer

    hour = tmp_path / "ticks/trade_date=2026-10-21/hour=10"
    hour.mkdir(parents=True)
    for i in range(4):
        (hour / f"capture=s{i}-worker=0-part=1-123.parquet").touch()
    clock, seen = [0], []

    def count(path):
        seen.append(path.name)
        clock[0] += 1
        return 2

    monkeypatch.setattr(ticks.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(footer, "parquet_footer_count", count)
    rows, state, _ = _capture_audit(tmp_path, {}, {}, deadline=2)
    assert rows[0]["known_count"] == 4 and rows[0]["count"] is None
    claimed = seen[0].split("-")[0].split("=")[1]
    owners = {1: (None, {"capture_id": claimed, "worker_index": 0})}
    rows, state, cache = _capture_audit(tmp_path, state, owners, deadline=2)
    assert rows[0]["known_count"] == 2 and rows[0]["count"] is None and cache.footer_reads == 0
    rows, state, cache = _capture_audit(tmp_path, state, owners)
    assert rows[0]["count"] == 6 and cache.footer_reads == 2 and len(set(seen)) == len(seen)
    rows, _, cache = _capture_audit(tmp_path, state, {})
    assert rows[0]["count"] == 8 and cache.footer_reads == 4


def test_capture_index_preserves_v2_and_rejects_corrupt_or_moving_evidence(tmp_path, monkeypatch):
    from stockagent.live import data_monitor_inventory as footer

    hour = tmp_path / "ticks/trade_date=2026-10-21/hour=10"
    hour.mkdir(parents=True)
    part = hour / "capture=demo-worker=0-part=1-123.parquet"
    part.touch()
    key = "unindexed-v2:sample:ticks:2026-10-21:hour=10:" + ticks._CaptureScope({}).key
    old = {"version": ticks.VERSION, "sources": {key: {"signature": [[str(hour), ticks._signature(hour)]],
           "value": {"files": 1, "invalid": 0, "count": 3, "pending": False}}}}
    monkeypatch.setattr(footer, "parquet_footer_count", lambda path: 3)
    rows, state, cache = _capture_audit(tmp_path, old, {}, deadline=0)
    assert rows[0]["known_count"] == 3 and cache.footer_reads == 0
    rows, state, cache = _capture_audit(tmp_path, state, {})
    assert rows[0]["count"] == 3 and cache.footer_reads == 0
    entry = next(v["value"] for k, v in state["sources"].items() if ":hour=10" in k)
    entry["dependencies"] = [[], []]
    owners = {1: (None, {"capture_id": "other", "worker_index": 1})}
    rows, state, cache = _capture_audit(tmp_path, state, owners)
    assert rows[0]["count"] == 3 and cache.footer_reads == 1

    def change(path):
        (hour / "changed.parquet").touch()
        return 3

    monkeypatch.setattr(footer, "parquet_footer_count", change)
    rows, state, cache = _capture_audit(tmp_path, {}, {})
    assert cache.errors == 1 and rows[0]["count"] is None
    assert not any(":hour=10" in k for k in state["sources"])
    monkeypatch.setattr(footer, "parquet_footer_count", lambda path: None)
    rows, _, cache = _capture_audit(tmp_path, state, {})
    assert rows[0]["count"] is None and rows[0]["invalid_files"] == 2
