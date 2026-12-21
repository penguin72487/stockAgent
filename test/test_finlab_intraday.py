from datetime import UTC, date, datetime, timedelta
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import pandas as pd
import pytest
from finlab.exceptions import DataError

from scripts.download_finlab_intraday import (
    _checked_this_cycle, _partition_paths, _stored_receipt, _task_days, _validate_frame,
    fetch_partition, record_failed_partition, sync,
)
from scripts.download_finlab_history import safe_stem


@pytest.fixture
def enrolled_intraday(tmp_path, monkeypatch):
    from scripts import download_finlab_intraday as source
    from stockagent.data import working_parquet
    from stockagent.data_sync import dataset_version_layout, source_seals, workspace_volume

    repo = tmp_path / "repo"
    root = repo / "data_finlab"
    root.mkdir(parents=True)
    workspace = tmp_path / "scratch"
    (workspace / "migration").mkdir(mode=0o700, parents=True)
    cfg = {"mount_point": str(workspace), "minimum_free_bytes": 1024**3}
    monkeypatch.setattr(source, "REPO_ROOT", repo)
    monkeypatch.setattr(source_seals, "_REPO", repo)
    monkeypatch.setattr(dataset_version_layout, "version_policy", lambda _: {"roots": {"data_finlab": {}}})
    monkeypatch.setattr(workspace_volume, "configuration", lambda: cfg)
    monkeypatch.setattr(workspace_volume, "check", lambda **kw: {"state": "mounted"})
    monkeypatch.setattr(workspace_volume, "native_identity", lambda c: {"registration": True, "free_bytes": 2**31})
    calls = []

    def admit(selected, size, *, wait_for_sample):
        assert selected == root and size > 0 and wait_for_sample is False
        calls.append(size)
        return {"state": "admitted", "available_bytes": 2**31, "physical_free_bytes": 2**31}

    monkeypatch.setattr(working_parquet, "admit_source_growth", admit)
    return root, workspace / "migration/producer-source-seals-v1/data_finlab.sqlite", calls


def test_finlab_day_seals_route_after_window_and_restore_correction(enrolled_intraday, monkeypatch):
    from contextlib import closing
    import hashlib
    import sqlite3
    from scripts import download_finlab_intraday as source
    from stockagent.data_sync import packed_snapshots as packed
    root, index, calls = enrolled_intraday
    cold = root.parent / "D"
    monkeypatch.setattr(packed, "_NATIVE_IMMUTABLE_ROOTS", frozenset({cold}))
    key = "tw_tick:2330"
    days = [date(2026, 6, day) for day in (1, 2)]
    second = _tick_frame()
    second["trade_date"] = "2026-06-02"
    second["timestamp"] += timedelta(days=1)
    with patch("finlab.data.get", return_value=pd.concat([_tick_frame(), second])) as api:
        result = source.fetch_partitions(root, key, days, now=datetime.now(UTC), reference_root=cold)
    assert api.call_count == 1 and len(calls) == 1 and result["sdk_calls"] == 1
    with closing(sqlite3.connect(index)) as db:
        assert db.execute("SELECT count(*) FROM batches").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM members").fetchone()[0] == 2
    prior = [_stored_receipt(_partition_paths(root, key, d)[0], root, key, d, verify_hash=True) for d in days]
    immutable = {item["parquet_path"] for item in prior}
    assert all((root / p).stat().st_mode & 0o222 == 0 for p in immutable)
    first = packed.publish_packed_snapshot(cold, "feed", root, node_id="test", pack_layout="source-dataset-v1")
    amended = _tick_frame()
    amended.loc[0, "close"] = 105.0
    current = source.persist_partition_frame(root, key, days[0], amended, reference_root=cold)
    assert current["sha256"] != prior[0]["sha256"]
    original = packed._hash_source_entry

    def observe(selected, entry, **kw):
        assert entry.path not in immutable
        return original(selected, entry, **kw)

    monkeypatch.setattr(packed, "_hash_source_entry", observe)
    second = packed.publish_packed_snapshot(cold, "feed", root, pack_layout="source-dataset-v1",
        require_previous_files_present=True, expected_incremental_base=(first.manifest["snapshot_id"], first.manifest_sha256))
    assert second.manifest["archive"]["producer_seal_reuse"] == {
        "files": 2, "logical_bytes": sum(item["parquet_size_bytes"] for item in prior)}
    for selected, expected in ((first, prior[0]), (second, current)):
        dest = packed.fetch_packed_snapshot(cold, root.parent / "restored", selected)
        assert _stored_receipt(_partition_paths(dest, key, days[0])[0], dest, key, days[0], verify_hash=True) == expected
        assert hashlib.sha256((dest / prior[0]["parquet_path"]).read_bytes()).hexdigest() == prior[0]["sha256"]


def test_finlab_stamps_reject_drift_and_ambiguous_paths(enrolled_intraday):
    from contextlib import ExitStack
    import os
    import stat
    from scripts import download_finlab_intraday as source
    from stockagent.data_sync import packed_snapshots as packed, source_seals
    root, index, _ = enrolled_intraday
    key, day = "tw_tick:2330", date(2026, 6, 1)
    item = source.persist_partition_frame(root, key, day, _tick_frame(), reference_root=root.parent)
    path = root / item["parquet_path"]
    seal = source_seals.hash_sealed_member(path)
    before = index.read_bytes()
    assert source._index_partitions(root, [seal]) and before == index.read_bytes()
    prior = {"sha256": seal.sha256, "size": seal.identity[2]}
    entry = packed._SourceEntry(item["parquet_path"], "file", stat.S_IMODE(path.stat().st_mode),
                                seal.identity[2], source_stat=seal.identity)
    with ExitStack() as stack:
        proof = source_seals.open_source_seals(stack, root)
        assert not proof.match(entry, None)
        assert not proof.match(entry, prior | {"sha256": "a"*64})
        assert proof.match(entry, prior)
        proof.boot = "other"
        assert not proof.match(entry, prior)
    os.link(path, root / "another-name")
    assert not source._index_partitions(root, [seal])
    with ExitStack() as stack:
        proof = source_seals.open_source_seals(stack, root)
        assert not proof.match(entry, prior)
        old = path.stat()
        path.chmod(0o600)
        with path.open("r+b") as out:
            out.write(b"BAD!")
        path.chmod(0o400)
        os.utime(path, ns=(old.st_atime_ns, old.st_mtime_ns))
        entry.source_stat = source_seals.generation(path.lstat())
        assert not proof.match(entry, prior)
    old_receipt = _partition_paths(root, key, day)[0].read_bytes()
    with pytest.raises(ValueError, match="object hash mismatch"):
        source.persist_partition_frame(root, key, day, _tick_frame(), reference_root=root.parent)
    assert _partition_paths(root, key, day)[0].read_bytes() == old_receipt


@pytest.mark.parametrize("fault", ["receipt", "staging", "admission", "db", "closed"])
def test_finlab_sidecar_never_reissues_or_precedes_receipt(enrolled_intraday, monkeypatch, fault):
    from scripts import download_finlab_intraday as source
    from stockagent.data_sync import source_seals
    root, index, calls = enrolled_intraday
    key, day = "tw_tick:2330", date(2026, 6, 1)
    def fail(*args, **kwargs):
        raise OSError("interrupted")
    def short(*args, **kwargs):
        args[1].write(b"prefix")
        fail()
    if fault == "receipt":
        monkeypatch.setattr(source, "_atomic_json", fail)
    if fault == "staging":
        monkeypatch.setattr(source, "write_parquet", short)
    if fault == "admission":
        monkeypatch.setattr(source_seals, "_writable_index", fail)
    if fault == "db":
        monkeypatch.setattr(source_seals, "_open", fail)
    frame = _tick_frame()
    if fault == "closed":
        frame = pd.DataFrame()
        frame.attrs["closed_dates"] = [day.isoformat()]
    receipt = _partition_paths(root, key, day)[0]
    with patch("finlab.data.get", return_value=frame) as api:
        if fault in {"receipt", "staging"}:
            with pytest.raises(OSError, match="interrupted"):
                source.fetch_partition(root, key, day, now=datetime.now(UTC), reference_root=root.parent)
            assert not receipt.exists()
        else:
            result = source.fetch_partition(root, key, day, now=datetime.now(UTC), reference_root=root.parent)
            assert _stored_receipt(receipt, root, key, day, verify_hash=True) == result
        assert api.call_count == 1
    assert not index.exists() and len(calls) == int(fault == "db")
    assert not list(root.rglob("*.tmp"))


def test_finlab_seals_share_owner_wave(enrolled_intraday, monkeypatch):
    import sqlite3
    from contextlib import closing
    from multiprocessing.pool import ThreadPool
    import polars as pl
    from scripts import download_finlab_market_intraday as market
    from test_finlab_market_intraday import _fixture
    from scripts import finlab_volume_units as units
    root, index, calls = enrolled_intraday
    public = root.parent / "public"
    _fixture(public)
    monkeypatch.setattr(units, "DEFAULT_REFERENCE_ROOT", public)
    monkeypatch.setattr(market, "credential_available", lambda: True)
    monkeypatch.setattr(market, "_general_work_admission", lambda *a, **kw: {"supplemental_allowed": True})
    monkeypatch.setattr(market, "quota_room_mb", lambda: (1000, 5000))
    monkeypatch.setattr(market, "_minute_pool", lambda workers, **kw: ThreadPool(workers))

    def get(key, *, start, end, **kw):
        assert start == end
        value = _minute_frame()
        value["stock_id"] = key.split(":")[1]
        value["trade_date"] = start
        value["timestamp"] = pd.to_datetime([start + "T09:00:00+08:00"])
        return pl.from_pandas(value)

    with patch("finlab.data.get", side_effect=get) as api:
        summary = market.sync_market(root, public, start=date(2026, 8, 19), end=date(2026, 9, 24),
            limit=2, reserve_mb=50, minimum_free_gb=0, now=datetime.now(UTC),
            workers=2, range_calendar_days=1, kind="tw_minute")
    assert api.call_count == 2
    assert summary["by_kind"]["tw_minute"]["direct_api_partitions"] == 2 and len(calls) == 1
    with closing(sqlite3.connect(index)) as db:
        assert db.execute("SELECT count(*) FROM members").fetchone() == (2,)
    assert "_sealed" not in json.dumps(summary)


def _tick_frame() -> pd.DataFrame:
    return pd.DataFrame({
        "stock_id": ["2330", "2330"],
        "trade_date": ["2026-06-01", "2026-06-01"],
        "timestamp": pd.to_datetime([
            "2026-06-01T09:00:00+08:00", "2026-06-01T09:00:00+08:00",
        ]),
        "sequence": [1, 2], "close": [100.0, 101.0], "volume": [1, 2],
    })


def _minute_frame() -> pd.DataFrame:
    return pd.DataFrame({
        "stock_id": ["2330"], "trade_date": ["2026-06-01"],
        "timestamp": pd.to_datetime(["2026-06-01T09:00:00+08:00"]),
        "open": [100.0], "high": [101.0], "low": [99.0],
        "close": [100.5], "volume": [1000],
    })


def test_source_cooldown_rechecks_when_expired_not_next_account_day(tmp_path):
    day, key = date(2026, 6, 1), "tw_minute:2330"
    with patch("scripts.download_finlab_intraday._transport_metrics", return_value={}):
        assert record_failed_partition(tmp_path, key, day, DataError("rate_limited: fixture")) == "source_rate_limited"
    path = _partition_paths(tmp_path, key, day)[1]
    payload = json.loads(path.read_text())
    before = datetime.fromisoformat(payload["attempted_at_utc"])
    retry = datetime.fromisoformat(payload["retry_at_utc"])
    assert _checked_this_cycle(path, "attempted_at_utc", before)
    assert not _checked_this_cycle(path, "attempted_at_utc", retry)
    assert retry-before == timedelta(seconds=60)


def test_conflict_attempts_stop_at_three_but_resume_after_next_reset(tmp_path):
    key, day = "tw_minute:2330", date(2026, 6, 1)
    for _ in range(3):
        record_failed_partition(tmp_path, key, day, DataError("request_conflict: fixture"))
    path = _partition_paths(tmp_path, key, day)[1]
    payload = json.loads(path.read_text())
    assert payload["cycle_attempts"] == 3 and payload["retry_exhausted"] is True
    retry = datetime.fromisoformat(payload["retry_at_utc"])
    assert _checked_this_cycle(path, "attempted_at_utc", retry)
    assert not _checked_this_cycle(path, "attempted_at_utc", retry+timedelta(days=1))


@pytest.mark.parametrize("column,value", [("open", float("nan")), ("close", float("inf")), ("low", -1)])
def test_minutes_reject_non_finite_or_non_positive_prices(column, value):
    frame = _minute_frame()
    frame.loc[0, column] = value
    with pytest.raises(ValueError, match="minute prices"):
        _validate_frame(frame, "tw_minute:2330", date(2026, 6, 1))


def test_minute_timestamp_day_and_alignment_must_match_the_partition():
    frame = _minute_frame()
    frame["timestamp"] = pd.to_datetime(["2026-06-02T09:00:00+08:00"])
    with pytest.raises(ValueError, match="Taipei trade date"):
        _validate_frame(frame, "tw_minute:2330", date(2026, 6, 1))
    frame["timestamp"] = pd.to_datetime(["2026-06-01T09:00:01+08:00"])
    with pytest.raises(ValueError, match="minute aligned"):
        _validate_frame(frame, "tw_minute:2330", date(2026, 6, 1))


def test_futures_minute_partition_retains_overnight_trade_date_and_native_scope(tmp_path):
    day = date(2026, 6, 1)
    frame = pd.DataFrame({
        'stock_id': ['TX_202606', 'TX_202606'], 'trade_date': ['2026-06-01', '2026-06-01'],
        'timestamp': pd.to_datetime(['2026-05-29T15:00:00+08:00', '2026-06-01T08:45:00+08:00']),
        'session': ['after_hours', 'regular'], 'open': [100., 101.], 'high': [100., 101.],
        'low': [100., 101.], 'close': [100., 101.], 'volume': [2, 1],
    })
    frame.attrs['volume_scope'] = 'outright_only'
    with patch('finlab.data.get', return_value=frame):
        receipt = fetch_partition(tmp_path, 'tw_futures_minute:TX_202606', day,
                                  now=datetime(2026, 9, 25, tzinfo=UTC), force_download=False)
    assert receipt['rows'] == 2
    assert receipt['source_grain'] == 'futures_contract_month_trade_day_left_labelled_minute'
    assert receipt['raw_volume_unit'] == 'contracts'
    assert receipt['canonical_volume_unit'] == 'contracts_not_independently_reconciled'
    assert receipt['volume_scope'] == 'outright_only'
    frame.attrs['volume_scope'] = 'all_trades'
    with pytest.raises(ValueError, match='outright-only'):
        _validate_frame(frame, 'tw_futures_minute:TX_202606', day)
    frame.attrs['volume_scope'] = 'outright_only'
    frame.loc[0, 'session'] = 'regular'
    with pytest.raises(ValueError, match='trade-date session'):
        _validate_frame(frame, 'tw_futures_minute:TX_202606', day)


def test_tick_same_timestamp_keeps_both_provider_rows():
    day = date(2026, 6, 1)
    frame = _tick_frame()
    assert _validate_frame(frame, "tw_tick:2330", day) == "downloaded_unverified_for_pit"
    with tempfile.TemporaryDirectory() as directory, patch(
        "finlab.data.get", return_value=frame,
    ) as get:
        root = Path(directory)
        receipt = fetch_partition(root, "tw_tick:2330", day,
                                  now=datetime(2026, 9, 25, tzinfo=UTC))
        assert receipt["rows"] == 2
        assert pd.read_parquet(root / receipt["parquet_path"])["sequence"].tolist() == [1, 2]
        assert _stored_receipt(
            root / "intraday/receipts" / safe_stem("tw_tick:2330") / "2026-06-01.json",
            root, "tw_tick:2330", day,
        ) is not None
        assert get.call_args.kwargs["start"] == "2026-06-01"
        assert get.call_args.kwargs["end"] == "2026-06-01"


def test_empty_day_requires_provider_closed_or_no_trade_evidence():
    day = date(2026, 6, 1)
    with pytest.raises(ValueError, match="lacks provider"):
        _validate_frame(pd.DataFrame(), "tw_minute:2330", day)
    closed = pd.DataFrame()
    closed.attrs["closed_dates"] = ["2026-06-01"]
    assert _validate_frame(closed, "tw_minute:2330", day) == "verified_closed_date"


def test_sync_accounts_for_unpublished_dates_without_inventing_rows():
    day = date(2026, 6, 1)
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        catalog = root / "catalog/discovery.json"
        catalog.parent.mkdir()
        catalog.write_text(json.dumps({"keys": ["tw_minute:2330", "tw_tick:2330"]}))
        with patch("scripts.download_finlab_intraday.credential_available", return_value=True), patch(
            "scripts.download_finlab_intraday.quota_room_mb", return_value=(1000.0, 5000.0),
        ), patch("finlab.data.get", side_effect=DataError("not_ready: unpublished")):
            result = sync(root, start=day, end=day, limit=2,
                          reserve_mb=50, now=datetime(2026, 9, 25, tzinfo=UTC))
        assert result["requested_weekday_partitions"] == 1
        assert result["receipted_partitions"] == 0
        assert result["remaining_partitions"] == 1
        assert result["by_key"]["tw_tick:2330"]["provider_not_ready_partitions"] == 1
        assert len(_task_days(day, day)) == 1
