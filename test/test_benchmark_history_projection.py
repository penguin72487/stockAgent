from __future__ import annotations

import hashlib
import json
import os
import pytest


def test_verified_empty_history_shard_is_not_a_cache_miss_or_proof_of_missing_financial_rows(tmp_path,monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR",str(tmp_path))
    state, day, generation = tmp_path/"state", "2026-12-10", "e"*64
    value = {"schema_version":dashboard._HISTORY_SESSION_PROJECTION_SCHEMA_VERSION,
             "session_date":day,"source_fingerprint":generation,"minute_axis":[],"minute_series":[],
             "series_summary":[]}
    entry = dashboard._persist_history_session_shard(state,value)
    def read(data):
        return dashboard._load_history_session_shard(state,session_date=day,entry=data,source_fingerprint=generation)
    assert entry["point_count"] == 0 and read(entry) == value
    for invalid in (None,False,-1,"0",1):
        assert read({**entry,"point_count":invalid}) is None
    assert read({**entry,"sha256":"0"*64}) is None


def test_date_picker_admits_actual_dated_projection_without_treating_roster_or_future_as_evidence(tmp_path,monkeypatch):
    from datetime import date
    from types import SimpleNamespace
    from stockagent.live import tw_day_trade_dashboard as dashboard
    day,today="2026-12-03",date(2026,12,11)
    calls=[]
    def selected(**kwargs):
        assert kwargs["selected_sessions"]==(day,)
        calls.append(day)
        return SimpleNamespace(marks_by_session={day:({"series":"benchmark"},)})
    monkeypatch.setattr(dashboard,"load_benchmark_projection",selected)
    assert dashboard._qualified_chart_date(tmp_path,day,today=today)
    assert not dashboard._qualified_chart_date(tmp_path,"2026-12-11",today=today)
    assert not dashboard._qualified_chart_date(tmp_path,"2026-12-12",today=today)
    assert calls==[day]
    monkeypatch.setattr(dashboard,"load_benchmark_projection",lambda **_: SimpleNamespace(marks_by_session={}))
    monkeypatch.setattr(dashboard.carried_valuation_view,"accepted",lambda *a,**k:{})
    assert not dashboard._qualified_chart_date(tmp_path,day,today=today)


def test_complete_benchmark_source_is_not_an_account_snapshot(tmp_path, monkeypatch):
    import stockagent.live.benchmark_history_projection as owner
    import stockagent.live.paper_mode_snapshot as snapshots
    from scripts.rebuild_tw_day_trade_minute_curves import _read_json

    path = tmp_path / "benchmark_history.json"
    payload = {"origins": {}, "marks": [{"audit_field_not_in_chart_projection": "x" * 100}]}
    path.write_text(json.dumps(payload))
    monkeypatch.setattr(snapshots, "MAX_SNAPSHOT_BYTES", 32)
    assert _read_json(path) == payload
    monkeypatch.setattr(owner, "MAX_HISTORY_SOURCE_BYTES", 32)
    with pytest.raises(ValueError, match="bounded regular"):
        _read_json(path)


def test_complete_benchmark_source_refuses_redirected_or_wrong_named_files(tmp_path):
    from stockagent.live.benchmark_history_projection import read_benchmark_history_payload

    path = tmp_path / "other.json"
    path.write_text('{"origins": {}, "marks": []}')
    with pytest.raises(ValueError, match="canonical filename"):
        read_benchmark_history_payload(path)
    alias = tmp_path / "benchmark_history.json"
    alias.symlink_to(path)
    with pytest.raises(OSError):
        read_benchmark_history_payload(alias)
from datetime import datetime, timedelta
from pathlib import Path

from stockagent.live.benchmark_history_projection import (
    adopt_benchmark_projection,
    load_benchmark_projection,
    projection_delta_path,
    projection_head_path,
    write_benchmark_projection,
)
from stockagent.live.tw_day_trade_dashboard import build_dashboard_history_snapshot
from scripts.promote_tw_day_trade_replay import _validate_benchmarks


def _benchmark_mark(session_date: str, minute: str, equity: float) -> dict[str, object]:
    return {
        "benchmark_id": "benchmark_0050",
        "session_date": session_date,
        "minute": f"{session_date}T{minute}+08:00",
        "initial_capital_twd": 100.0,
        "total_equity_twd": equity,
        "last_mark_price": equity,
        "large_repeated_provenance": "endpoint only",
    }


def _source_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_adoption_rebinds_large_source_without_relaxing_snapshot_limit(tmp_path, monkeypatch):
    from stockagent.live import paper_mode_snapshot
    old, target = tmp_path / "derived", tmp_path / "candidate"
    old.mkdir()
    target.mkdir()
    marks = [_benchmark_mark("2026-08-13", "09:00", 101.),
             _benchmark_mark("2026-08-13", "13:30", 102.)]
    original, copied = old / "benchmark_history.json", target / "benchmark_history.json"
    original.write_text(json.dumps({"marks": marks, "full_provenance": "x" * 4096}))
    copied.write_bytes(original.read_bytes())
    os.utime(copied, ns=(1, 1))  # byte equality is not a file-generation match.
    digest = _source_sha256(original)
    write_benchmark_projection(state_dir=old, source_path=original, source_sha256=digest,
        origins={"benchmark_0050": {"entry_price": 100.}}, marks=marks, created_at="first")
    monkeypatch.setattr(paper_mode_snapshot, "MAX_SNAPSHOT_BYTES", 1024)
    with pytest.raises(ValueError, match="bounded"):
        paper_mode_snapshot.read_paper_state(copied)
    receipt = adopt_benchmark_projection(state_dir=target, source_state_dir=old,
        expected_source_sha256=digest, created_at="adopted")
    assert receipt["projection_sessions"] == 1
    current = load_benchmark_projection(state_dir=target, source_path=copied)
    source = load_benchmark_projection(state_dir=old, source_path=original)
    assert current.session_entries == source.session_entries
    assert current.marks == source.marks
    assert current.source_modified_ns != source.source_modified_ns
    stable_delta = projection_delta_path(target).read_bytes()
    adopt_benchmark_projection(state_dir=target, source_state_dir=old,
        expected_source_sha256=digest, created_at="retried")
    assert projection_delta_path(target).read_bytes() == stable_delta
    copied.write_text("{}")
    with pytest.raises(ValueError, match="content differs"):
        adopt_benchmark_projection(state_dir=target, source_state_dir=old,
            expected_source_sha256=digest, created_at="tampered")


def test_adoption_rejects_corrupt_shards_and_keeps_legacy_absence(tmp_path):
    old, target = tmp_path / "derived", tmp_path / "candidate"
    old.mkdir()
    target.mkdir()
    original, copied = old / "benchmark_history.json", target / "benchmark_history.json"
    marks = [_benchmark_mark("2026-08-13", "09:00", 101.)]
    original.write_text(json.dumps({"marks": marks}))
    copied.write_bytes(original.read_bytes())
    digest = _source_sha256(original)
    assert adopt_benchmark_projection(state_dir=target, source_state_dir=old,
        expected_source_sha256=digest, created_at="legacy") is None
    write_benchmark_projection(state_dir=old, source_path=original, source_sha256=digest,
        origins={}, marks=marks, created_at="first")
    head = json.loads(projection_head_path(old).read_bytes())
    (old / "benchmark_history_projection/v1" / head["sessions"]["2026-08-13"]["path"]).write_bytes(b"bad")
    with pytest.raises(ValueError, match="invalid or stale"):
        adopt_benchmark_projection(state_dir=target, source_state_dir=old,
            expected_source_sha256=digest, created_at="corrupt")


def test_benchmark_validator_uses_hash_matched_projection_and_falls_back_on_corruption(
    tmp_path: Path, monkeypatch,
) -> None:
    from scripts import promote_tw_day_trade_replay as promotion

    session_date = "2026-08-13"
    marks = [
        {
            "benchmark_id": benchmark_id,
            "session_date": session_date,
            "minute": (datetime.fromisoformat(f"{session_date}T{start}+08:00")
                       + timedelta(minutes=index)).isoformat(timespec="minutes"),
        }
        for benchmark_id, start, count in (
            ("benchmark_0050", "09:00", 271),
            ("benchmark_2330", "09:00", 271),
            ("benchmark_tx_continuous", "08:45", 300),
        )
        for index in range(count)
    ]
    source = tmp_path / "benchmark_history.json"
    source.write_text(json.dumps({"marks": marks}), encoding="utf-8")
    write_benchmark_projection(
        state_dir=tmp_path,
        source_path=source,
        source_sha256=_source_sha256(source),
        origins={},
        marks=marks,
        created_at="2026-08-13T14:00:00+08:00",
    )
    with monkeypatch.context() as patch:
        patch.setattr(promotion, "_load_object", lambda _path: (_ for _ in ()).throw(
            AssertionError("verified projection should avoid decoding canonical JSON")
        ))
        result = _validate_benchmarks(tmp_path, completed_session_dates=[session_date])
    assert result["rows"] == {
        "benchmark_0050": 271,
        "benchmark_2330": 271,
        "benchmark_tx_continuous": 300,
    }

    head = json.loads(projection_head_path(tmp_path).read_text(encoding="utf-8"))
    shard = tmp_path / "benchmark_history_projection/v1" / head["sessions"][session_date]["path"]
    shard.write_bytes(b"corrupt")
    assert _validate_benchmarks(tmp_path, completed_session_dates=[session_date])["rows"] == result["rows"]


def test_benchmark_projection_is_immutable_incremental_and_private(tmp_path: Path) -> None:
    source = tmp_path / "benchmark_history.json"
    first_marks = [
        _benchmark_mark("2026-08-13", "09:00", 101.0),
        _benchmark_mark("2026-08-13", "13:30", 102.0),
        _benchmark_mark("2026-08-14", "09:00", 103.0),
    ]
    source.write_text(json.dumps({"marks": first_marks}) + "\n", encoding="utf-8")
    first = write_benchmark_projection(
        state_dir=tmp_path,
        source_path=source,
        source_sha256=_source_sha256(source),
        origins={"benchmark_0050": {"entry_price": 100.0}},
        marks=first_marks,
        created_at="2026-08-14T14:00:00+08:00",
    )
    head = json.loads(projection_head_path(tmp_path).read_text())
    old_path = head["sessions"]["2026-08-13"]["path"]
    old_digest = head["sessions"]["2026-08-13"]["sha256"]
    assert first["projection_changed_sessions"] == ["2026-08-13", "2026-08-14"]

    changed_marks = [*first_marks, _benchmark_mark("2026-08-15", "09:00", 104.0)]
    source.write_text(json.dumps({"marks": changed_marks}) + "\n", encoding="utf-8")
    second = write_benchmark_projection(
        state_dir=tmp_path,
        source_path=source,
        source_sha256=_source_sha256(source),
        origins={"benchmark_0050": {"entry_price": 100.0}},
        marks=changed_marks,
        created_at="2026-08-15T14:00:00+08:00",
    )
    current = json.loads(projection_head_path(tmp_path).read_text())

    assert second["projection_changed_sessions"] == ["2026-08-15"]
    assert current["sessions"]["2026-08-13"]["path"] == old_path
    assert current["sessions"]["2026-08-13"]["sha256"] == old_digest
    assert len(projection_delta_path(tmp_path).read_text().splitlines()) == 3
    stable_head_stat = projection_head_path(tmp_path).stat()
    stable_delta = projection_delta_path(tmp_path).read_bytes()
    unchanged = write_benchmark_projection(
        state_dir=tmp_path,
        source_path=source,
        source_sha256=_source_sha256(source),
        origins={"benchmark_0050": {"entry_price": 100.0}},
        marks=changed_marks,
        created_at="2026-08-15T14:01:00+08:00",
    )
    assert unchanged["projection_changed_sessions"] == []
    assert projection_head_path(tmp_path).stat() == stable_head_stat
    assert projection_delta_path(tmp_path).read_bytes() == stable_delta
    assert oct(projection_head_path(tmp_path).stat().st_mode & 0o777) == "0o600"
    for entry in current["sessions"].values():
        shard = tmp_path / "benchmark_history_projection/v1" / entry["path"]
        assert oct(shard.stat().st_mode & 0o777) == "0o600"

    selected = load_benchmark_projection(
        state_dir=tmp_path,
        source_path=source,
        selected_sessions=["2026-08-15"],
    )
    assert selected is not None
    assert list(selected.marks_by_session) == ["2026-08-15"]
    assert set(selected.session_entries) == {
        "2026-08-13",
        "2026-08-14",
        "2026-08-15",
    }


def test_dashboard_session_projection_rebuilds_only_appended_day(
    tmp_path: Path, monkeypatch
) -> None:
    state = tmp_path / "state"
    cache = tmp_path / "cache"
    state.mkdir()
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    (state / "state.json").write_text(
        json.dumps({"product": "tw_day_trade"}) + "\n", encoding="utf-8"
    )
    marks_path = state / "marks.jsonl"

    def mark(session_date: str, equity: float) -> dict[str, object]:
        return {
            "market": "tw_day_trade",
            "session_date": session_date,
            "minute": f"{session_date}T09:01+08:00",
            "initial_capital_twd": 100.0,
            "total_equity_twd": equity,
            "historical_minute_replay": True,
            "fresh_trade_notional_coverage_ratio": 0.75,
        }

    rows = [mark("2026-08-13", 101.0), mark("2026-08-14", 102.0)]
    marks_path.write_text(
        "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
    )
    baseline = build_dashboard_history_snapshot(
        state_dir=state,
        range_key="all",
        resolution="1m",
        history_encoding="minute_columns_v2",
        use_memory_cache=False,
        use_persistent_cache=False,
        use_session_projection=False,
    )
    bootstrap = build_dashboard_history_snapshot(
        state_dir=state,
        range_key="all",
        resolution="1m",
        history_encoding="minute_columns_v2",
        use_memory_cache=False,
        use_persistent_cache=False,
    )
    assert bootstrap == baseline

    with marks_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(mark("2026-08-15", 103.0)) + "\n")
    from stockagent.live import tw_day_trade_dashboard as dashboard

    original = dashboard._rows_for_sessions
    selected: list[tuple[str, ...]] = []

    def observed(*args, **kwargs):
        selected.append(tuple(args[1]))
        return original(*args, **kwargs)

    monkeypatch.setattr(dashboard, "_rows_for_sessions", observed)
    incremental = build_dashboard_history_snapshot(
        state_dir=state,
        range_key="all",
        resolution="1m",
        history_encoding="minute_columns_v2",
        use_memory_cache=False,
        use_persistent_cache=False,
    )
    full = build_dashboard_history_snapshot(
        state_dir=state,
        range_key="all",
        resolution="1m",
        history_encoding="minute_columns_v2",
        use_memory_cache=False,
        use_persistent_cache=False,
        use_session_projection=False,
    )

    assert incremental == full
    assert selected == [("2026-08-15",), ("2026-08-15",)]
    root = dashboard._history_session_projection_root(state)
    assert root is not None
    assert len((root / "delta.jsonl").read_text().splitlines()) == 3
    assert all((path.stat().st_mode & 0o777) == 0o600 for path in root.rglob("*") if path.is_file())


def test_corrupt_benchmark_projection_fails_closed(tmp_path: Path) -> None:
    source = tmp_path / "benchmark_history.json"
    marks = [_benchmark_mark("2026-08-13", "09:00", 101.0)]
    source.write_text(json.dumps({"marks": marks}) + "\n", encoding="utf-8")
    write_benchmark_projection(
        state_dir=tmp_path,
        source_path=source,
        source_sha256=_source_sha256(source),
        origins={},
        marks=marks,
        created_at="2026-08-13T14:00:00+08:00",
    )
    head = json.loads(projection_head_path(tmp_path).read_text())
    shard = tmp_path / "benchmark_history_projection/v1" / head["sessions"]["2026-08-13"]["path"]
    descriptor = os.open(shard, os.O_WRONLY | os.O_TRUNC)
    try:
        os.write(descriptor, b"corrupt")
    finally:
        os.close(descriptor)

    assert (
        load_benchmark_projection(state_dir=tmp_path, source_path=source) is None
    )


@pytest.mark.parametrize("product", ["tw_day_trade", "tw_overnight"])
def test_many_new_sessions_corrections_and_removals_never_rebuild_unchanged_days(
    tmp_path, monkeypatch, product,
):
    from stockagent.live import tw_day_trade_dashboard as dashboard
    state, cache = tmp_path / "state", tmp_path / "cache"
    state.mkdir()
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    markets = [f"mode-{index}" for index in range(5)]
    (state / "state.json").write_text(json.dumps({"product": product, "enabled_markets": markets}))
    path = state / "marks.jsonl"
    rows = [{"market": market, "session_date": (datetime(2026, 8, 3) + timedelta(days=day)).date().isoformat(),
             "minute": (datetime(2026, 8, 3, 13, 30) + timedelta(days=day)).isoformat() + "+08:00",
             "initial_capital_twd": 1000.0, "total_equity_twd": 1000.0 + day + index / 10}
            for day in range(16) for index, market in enumerate(markets)]
    arguments = dict(state_dir=state, range_key="all", resolution="1m",
                     history_encoding="minute_columns_v2", use_memory_cache=False, use_persistent_cache=False)
    path.write_text("".join(json.dumps(row) + "\n" for row in rows[:5]))
    build_dashboard_history_snapshot(**arguments)
    old_head = dashboard._history_session_head(state)
    old_entry = old_head["sessions"]["2026-08-03"]
    with path.open("a") as stream:
        stream.write("".join(json.dumps(row) + "\n" for row in rows[5:]))
    incremental = build_dashboard_history_snapshot(**arguments)
    work = dashboard.history_projection_work(state)
    assert work["available_sessions"] == 16
    assert work["reused_sessions"] == 1
    assert len(work["rebuilt_sessions"]) == 15
    assert dashboard._history_session_head(state)["sessions"]["2026-08-03"] == old_entry

    assert incremental == build_dashboard_history_snapshot(**arguments, use_session_projection=False)

    # Same byte spans after a correction must not resurrect old SHA digests.
    rows[5]["total_equity_twd"] += 1
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    corrected = build_dashboard_history_snapshot(**arguments)
    assert dashboard.history_projection_work(state)["rebuilt_sessions"] == ["2026-08-04"]
    assert corrected == build_dashboard_history_snapshot(**arguments, use_session_projection=False)
    retained = [row for row in rows if row["session_date"] != "2026-08-05"]
    path.write_text("".join(json.dumps(row) + "\n" for row in retained))
    removed = build_dashboard_history_snapshot(**arguments)
    work = dashboard.history_projection_work(state)
    assert work["removed_sessions"] == ["2026-08-05"]
    assert work["rebuilt_sessions"] == []
    assert removed == build_dashboard_history_snapshot(**arguments, use_session_projection=False)
    assert dashboard._history_session_head(state)["sessions"]["2026-08-03"] == old_entry

    # A repair may correct an old complete row and append on the SAME inode.
    # Growth is not proof of an unchanged prefix, even with identical spans.
    retained[5]["total_equity_twd"] += 2
    extra = {**retained[-1], "session_date": "2026-08-20",
             "minute": "2026-08-20T13:30:00+08:00"}
    with path.open("r+") as stream:
        stream.write("".join(json.dumps(row) + "\n" for row in [*retained, extra]))
        stream.truncate()
    repaired_and_extended = build_dashboard_history_snapshot(**arguments)
    work = dashboard.history_projection_work(state)
    assert work["rebuilt_sessions"] == ["2026-08-04", "2026-08-20"]
    assert repaired_and_extended == build_dashboard_history_snapshot(**arguments, use_session_projection=False)
