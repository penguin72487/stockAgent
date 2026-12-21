"""A backfilled account may append old dates after other accounts' newer rows."""

from datetime import datetime, time, timedelta
import json
import os
from pathlib import Path
import shutil
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from stockagent.live import tw_day_trade_dashboard as dashboard


DAY = "2026-09-24"
TAIPEI = ZoneInfo("Asia/Taipei")


def test_day_trade_follows_verified_calendar_at_eight_without_changing_overnight(monkeypatch):
    def verified(day, **_options):
        holiday = day.isoformat() == "2026-12-07"
        return day.weekday() < 5 and not holiday, "official_fixture"

    monkeypatch.setattr(dashboard, "verified_tw_stock_session_day", verified)
    dashboard._session_clock_cached.cache_clear()
    try:
        for stamp, display, next_, rollover in (
            ("2026-12-04T07:59:59.999999", "2026-12-03", "2026-12-04", time(8)),
            ("2026-12-04T08:00:00", "2026-12-04", "2026-12-08", time(8)),
            ("2026-12-07T08:00:00", "2026-12-04", "2026-12-08", time(8)),
            ("2026-12-04T08:00:00", "2026-12-03", "2026-12-04", time(13)),
        ):
            now = datetime.fromisoformat(stamp).replace(tzinfo=TAIPEI)
            args = {"rollover_local_time": rollover} if rollover == time(13) else {}
            clock = dashboard.dashboard_session_clock(now, **args)
            assert clock["display_session_date"] == display
            assert clock["next_rollover_at"] == f"{next_}T{rollover.isoformat()}+08:00"
            assert clock["calendar_verified"] and clock["readiness_implied"] is False
    finally:
        dashboard._session_clock_cached.cache_clear()


def test_complete_session_index_handoff_rejects_a_live_append_as_retryable(tmp_path, monkeypatch):
    source = tmp_path / "marks.jsonl"
    prior = {"session_date": DAY, "market": "m", "value": 1}
    later = {"session_date": "2026-09-25", "market": "m", "value": 2}
    source.write_text(json.dumps(prior)+"\n")
    index = dashboard._ledger_session_index
    def advance(path, **options):
        with source.open("a") as stream:
            stream.write(json.dumps(later)+"\n")
        return index(path, **options)
    monkeypatch.setattr(dashboard, "_ledger_session_index", advance)
    with pytest.raises(dashboard.DashboardSnapshotChanged, match="before index handoff"):
        dashboard._tail_for_session(source, None, DAY, recorded_at_fallback=True)
    monkeypatch.setattr(dashboard, "_ledger_session_index", index)
    assert dashboard._tail_for_session(source, None, DAY, recorded_at_fallback=True) == [prior]


def test_reducing_disjoint_sessions_is_exactly_the_full_revision_oracle():
    import polars as pl

    rows = [(day, mode, sig, symbol, n) for day in (DAY, "2026-09-25")
            for mode in ("a","b") for n, (sig,symbol) in enumerate((
                ("old","removed"),("new","x"),("old","never-revive"),("new","y"),("new","x"),
            ))]
    rows.extend([("2026-09-25","b",None,"unaccepted",9)])
    frame = pl.DataFrame(rows,schema=["session_date","market","signal_id","symbol","n"],orient="row")
    # Independent oracle: it must remove dropped symbols and keep the *last*
    # duplicate, including when a later repair mentioned an old decision.
    ids={(r[0],r[1]):r[2] for r in rows}
    last={(r[0],r[1],r[3]):i for i,r in enumerate(rows) if r[2] is not None and ids[r[:2]]==r[2]}
    expected=[r for i,r in enumerate(rows) if last.get((r[0],r[1],r[3]))==i]
    partial=[dashboard._select_latest_signal_symbols(part,pl) for part in frame.partition_by("session_date",maintain_order=True)]
    assert pl.concat(partial).rows()==expected==dashboard._select_latest_signal_symbols(frame.lazy(),pl).collect().rows()


def test_replay_latest_mark_is_chronological_after_overwriting_prior_minute():
    # An original 13:30 mark can precede a later-appended full-session replay.
    # Dict assignment keeps the old key position even when its value changes.
    rows = [
        {"market": "m", "minute": "2026-11-17T13:30+08:00", "open_position_count": 2},
        {"market": "m", "minute": "2026-11-17T11:41+08:00", "open_position_count": 2},
        {"market": "m", "minute": "2026-11-17T09:01+08:00", "open_position_count": 3},
        {"market": "m", "minute": "2026-11-17T13:30+08:00", "open_position_count": 0},
    ]
    latest = {(row["market"], row["minute"]): row for row in rows}
    ordered = dashboard._ordered_latest_minute_values(latest)
    assert [row["minute"] for row in ordered] == [
        "2026-11-17T09:01+08:00", "2026-11-17T11:41+08:00",
        "2026-11-17T13:30+08:00"]
    assert ordered[-1]["open_position_count"] == 0


@pytest.mark.parametrize("legacy_day", [False,True])
def test_latest_summary_without_repeated_grouping_preserves_complete_oracle(legacy_day):
    import polars as pl
    rows = [dict(session_date=(DAY+"T09:00" if legacy_day and i == 0 else DAY),
                 market=market, signal_id=("before" if legacy_day and i==0 else "now"),
                 symbol=str(i), target_weight=(i-1)*0.2, filled_shares=1000*i,
                 requested_shares=1000, reason="ready", status="ready", filled_weight=0.1*i,
                 __resolved_weight=(i-1)*0.2, __absolute_weight=abs((i-1)*0.2))
            for market in ("a","b") for i in range(3)]
    frame=pl.DataFrame(rows); selected=frame.filter(pl.col("symbol")!="1")
    capitals={"a":100_000., "b":1_000_000.}
    expected=dashboard._summarize_columnar_signals(frame,selected,capitals)
    assert dashboard._summarize_columnar_signals(frame,selected,capitals,latest_rows_proven=True)==expected


def test_bounded_signal_shard_reads_only_an_immutable_append_and_pads_new_columns(tmp_path, monkeypatch):
    from stockagent.live import paper_journal
    import polars as pl
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    source = tmp_path / "signals.jsonl"
    _write_rows(source, [{"session_date": DAY, "market": "m", "symbol": "2330"}])
    paper_journal.publish_snapshot(source, operation="seed")
    schema = {"session_date":"string","market":"string","symbol":"string","target_weight":"float"}
    before = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    opts = dict(source=source, session_date=DAY, projected_schema=schema)
    proof = {}
    assert dashboard._materialize_projected_ledger_session_bounded(index=before, diagnostic=proof, **opts)
    body = (json.dumps({"session_date": DAY, "market": "m", "symbol": "0050", "target_weight": .4})+"\n").encode()
    paper_journal.append_paper_journal(source, body)
    after = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert after.lineage == before.lineage and after.observed_size > before.observed_size
    assert dashboard._materialize_projected_ledger_session_bounded(index=after, diagnostic=proof, **opts)
    assert proof["rows"] == 2 and proof["reused_rows"] == 1 and proof["source_bytes_read"] == len(body)
    validated = dashboard._validated_projected_ledger_session_file(index=after, **opts)
    actual = pl.read_parquet(validated.path).to_dicts()
    assert [r["symbol"] for r in actual] == ["2330","0050"]
    assert [r["target_weight"] for r in actual] == [None,.4]
    altered = dashboard.replace(after, lineage="different-ancestry")
    assert dashboard._verified_session_projection_prefix(index=altered, **opts) is None


def test_dashboard_warm_does_not_rescan_large_legacy_signal_count(tmp_path, monkeypatch):
    source = tmp_path / "signals.jsonl"
    with source.open("wb") as stream:
        stream.truncate(64 * 1024 * 1024 + 1)
    monkeypatch.setattr(dashboard, "load_benchmark_projection",
                        lambda **_kwargs: SimpleNamespace(session_entries={}))
    monkeypatch.setattr(dashboard, "_position_history_index",
                        lambda _root: SimpleNamespace(entries={}))
    def indexed(path, **_kwargs):
        if Path(path).name == "signals.jsonl":
            pytest.fail("large legacy signal index must stay on demand")
        return None
    monkeypatch.setattr(dashboard, "_ledger_session_index", indexed)
    monkeypatch.setattr(dashboard, "_historical_position_count", lambda _root: 0)
    monkeypatch.setattr(dashboard, "_line_count",
                        lambda _path: pytest.fail("large legacy warm must not recount"))
    result = dashboard.warm_dashboard_session_indexes(state_dir=tmp_path)
    assert result["signals.jsonl"] is None
    assert result["signals.jsonl:line_count"] is None


def test_empty_session_uses_exact_immutable_head_without_full_journal_walk(tmp_path, monkeypatch):
    from stockagent.live import paper_journal

    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    source = tmp_path / "fills.jsonl"
    _write_rows(source, [{"session_date": DAY, "market": "m", "quantity": 1000}])
    paper_journal.publish_snapshot(source, operation="seed")
    index = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert index.journal_head

    def forbidden(*_args, **_kwargs):
        pytest.fail("unchanged empty session must not scan the historic journal")
    monkeypatch.setattr(dashboard, "open_paper_journal", forbidden)
    assert dashboard._rows_for_sessions(source, ["2026-09-25"], None) == {}
    index.journal_head = "0" * 64
    with pytest.raises(OSError, match="journal head changed"):
        dashboard._rows_for_sessions(source, ["2026-09-25"], None)


def test_immutable_session_index_append_uses_bounded_lineage(tmp_path, monkeypatch):
    from stockagent.live import paper_journal

    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    source = tmp_path / "fills.jsonl"
    _write_rows(source, [{"session_date": DAY, "market": "m", "quantity": 1000}])
    paper_journal.publish_snapshot(source, operation="seed")
    first = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    next_day = "2026-09-25"
    paper_journal.append_paper_journal(source, (json.dumps({
        "session_date": next_day, "market": "m", "quantity": 2000,
    }) + "\n").encode())
    with monkeypatch.context() as patch:
        patch.setattr(paper_journal, "open_paper_journal",
                      lambda *_a, **_k: pytest.fail("append must not walk full lineage"))
        second = dashboard._ledger_session_index(source, recorded_at_fallback=False)
        rows = dashboard._rows_for_sessions(source, [next_day], None)[next_day]
    assert second.lineage == first.lineage
    assert second.journal_head != first.journal_head
    assert next_day in second.spans
    assert rows[0]["quantity"] == 2000


@pytest.mark.parametrize("disk_only", [False, True])
@pytest.mark.parametrize("appended", [False, True])
def test_verified_clone_exchange_keeps_immutable_index_and_only_parses_new_rows(
    tmp_path, monkeypatch, disk_only, appended,
):
    from stockagent.live import paper_journal

    cache, live, successor = (tmp_path / name for name in ("cache", "live", "successor"))
    cache.mkdir()
    live.mkdir()
    source = live / "signals.jsonl"
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    _write_rows(source, [{"session_date": DAY, "market": "m", "symbol": "1234"}])
    paper_journal.publish_snapshot(source, operation="seed")
    before = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    schema = dashboard._SIGNAL_PAGE_COLUMN_TYPES
    assert dashboard._projected_ledger_session_frame(source, index=before, session_date=DAY, projected_schema=schema) is not None
    shutil.copytree(live, successor)
    incoming = successor / source.name
    paper_journal.rebind_cloned_journals(live, successor)
    next_day = "2026-09-25"
    if appended:
        paper_journal.append_paper_journal(
            incoming, b'{"session_date":"2026-09-25","market":"m","symbol":"4321"}\n')
    live.rename(tmp_path / "original_retained")
    successor.rename(live)
    if disk_only:
        dashboard._LEDGER_SESSION_INDEX_CACHE.pop((source.resolve(), False))

    parse = dashboard._ledger_line_session_date
    parsed = []

    def counted(line, **kwargs):
        parsed.append(line)
        return parse(line, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(dashboard, "_ledger_line_session_date", counted)
        patch.setattr(paper_journal, "open_paper_journal",
                      lambda *_a, **_k: pytest.fail("verified clone must not scan old content"))
        after = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert before.inode != after.inode
    assert after.lineage == before.lineage and after.spans[DAY] == before.spans[DAY]
    assert (after.line_count, len(parsed), next_day in after.spans) == (1 + int(appended), int(appended), appended)
    with monkeypatch.context() as patch:
        patch.setattr(dashboard, "_columnar_ledger_frame",
                      lambda *_a, **_k: pytest.fail("verified clone must retain its old session shard"))
        assert dashboard._projected_ledger_session_frame(
            source, index=after, session_date=DAY, projected_schema=schema)["symbol"].to_list() == ["1234"]
    assert dashboard._rows_for_sessions(source, [DAY], None)[DAY][0]["symbol"] == "1234"


@pytest.mark.parametrize("managed_replacement", [False, True])
def test_different_inode_different_history_requires_full_oracle(tmp_path, monkeypatch, managed_replacement):
    from stockagent.live import paper_journal

    cache, live, successor = (tmp_path / name for name in ("cache", "live", "successor"))
    cache.mkdir()
    live.mkdir()
    successor.mkdir()
    source = live / "signals.jsonl"
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    _write_rows(source, [{"session_date": DAY, "market": "m", "symbol": "1234"}])
    paper_journal.publish_snapshot(source, operation="seed")
    before = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    incoming = successor / source.name
    _write_rows(incoming, [{"session_date": "2026-09-25", "market": "m", "symbol": "4321"}])
    if managed_replacement:
        paper_journal.publish_snapshot(incoming, operation="seed")
    live.rename(tmp_path / "original_retained")
    successor.rename(live)
    dashboard._LEDGER_SESSION_INDEX_CACHE.pop((source.resolve(), False))

    after = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert before.inode != after.inode and before.observed_size == after.observed_size
    assert after.lineage != before.lineage
    assert sorted(after.spans) == ["2026-09-25"] and after.line_count == 1


@pytest.mark.parametrize("grow", [False, True])
def test_enrollment_reuses_a_byte_identical_legacy_index_and_closed_shard(tmp_path, monkeypatch, grow):
    from stockagent.live import paper_journal

    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    source = tmp_path / "signals.jsonl"
    _write_rows(source, [{"session_date": DAY, "market": "m", "signal_id": "a", "symbol": "1234"}])
    original = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    schema = dashboard._SIGNAL_PAGE_COLUMN_TYPES
    assert dashboard._materialize_projected_ledger_session_bounded(
        source, index=original, session_date=DAY, projected_schema=schema)
    proof = dashboard._validated_projected_ledger_session_file(
        source, index=original, session_date=DAY, projected_schema=schema, load_body=False)
    assert original.journal_head is None and proof is not None
    if grow:
        with source.open("ab") as stream:
            stream.write(b'{"session_date":"2026-09-25","quantity":42}\n')
    head = paper_journal.publish_snapshot(source, operation="seed")["head"]["sha256"]
    # Force a disk-only index handoff rather than depending on shared process state.
    dashboard._LEDGER_SESSION_INDEX_CACHE.clear()
    parse = dashboard._ledger_line_session_date
    parsed = []

    def counted(line, **kwargs):
        parsed.append(line)
        return parse(line, **kwargs)

    monkeypatch.setattr(dashboard, "_ledger_line_session_date", counted)
    current = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert current.journal_head == head and current.prefix_sha256 is None
    assert current.lineage == original.lineage and current.spans[DAY] == original.spans[DAY]
    assert current.line_count == 1 + int(grow)
    assert len(parsed) == int(grow)
    assert dashboard._validated_projected_ledger_session_file(
        source, index=current, session_date=DAY, projected_schema=schema, load_body=False) == proof
    assert dashboard._ledger_session_index(source, recorded_at_fallback=False) is current


def test_enrollment_rejects_rewritten_legacy_prefix_even_when_it_grows(tmp_path):
    from stockagent.live import paper_journal

    source = tmp_path / "signals.jsonl"
    _write_rows(source, [{"session_date": DAY, "market": "m"}])
    original = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    _write_rows(source, [{"session_date": "2026-09-25", "market": "m"},
                         {"session_date": "2026-09-28", "market": "m"}])
    paper_journal.publish_snapshot(source, operation="seed")
    current = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert current.inode == original.inode and current.observed_size > original.observed_size
    assert current.lineage != original.lineage
    assert sorted(current.spans) == ["2026-09-25", "2026-09-28"] and current.line_count == 2
    resealed = paper_journal.publish_snapshot(source, operation="replace")["head"]["sha256"]
    with pytest.raises(OSError, match="journal head changed"):
        dashboard._ledger_session_index(source, recorded_at_fallback=False)
    replaced = dashboard._ledger_session_index(source, recorded_at_fallback=False, force_refresh=True)
    assert replaced.journal_head == resealed and replaced.lineage != current.lineage


@pytest.mark.parametrize("count", [1, 18])
def test_signal_validation_preserves_request_scratch_order_and_invalid_shard(tmp_path, monkeypatch, count):
    days = [(datetime(2026,1,1) + timedelta(days=i)).date().isoformat() for i in range(count)]
    index = SimpleNamespace(spans={d: [(1,2)] for d in days})
    scratch = (object(), {"private": tmp_path})
    def validate(source, *, index, session_date, projected_schema, load_body):
        assert dashboard._SIGNAL_READ_SCRATCH.get() is scratch
        assert not load_body and projected_schema is dashboard._SIGNAL_PAGE_COLUMN_TYPES
        return None if session_date == days[-1] else session_date
    monkeypatch.setattr(dashboard, "_validated_projected_ledger_session_file", validate)
    token = dashboard._SIGNAL_READ_SCRATCH.set(scratch)
    try:
        actual = dashboard._validated_signal_days(tmp_path, index, ["no-span", *days])
        assert actual == [(d, d) for d in days[:-1]] + [(days[-1], None)]
        assert dashboard._SIGNAL_READ_SCRATCH.get() is scratch
    finally:
        dashboard._SIGNAL_READ_SCRATCH.reset(token)


def test_unchanged_historical_shard_reuses_digest_but_fences_rewrite(tmp_path, monkeypatch):
    import os
    from stockagent.live import paper_journal

    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    source = tmp_path / "signals.jsonl"
    _write_rows(source, [{"session_date": DAY, "market": "m", "quantity": 1000}])
    paper_journal.publish_snapshot(source, operation="seed")
    index = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    schema = dashboard._SIGNAL_PAGE_COLUMN_TYPES
    assert dashboard._materialize_projected_ledger_session_bounded(
        source, index=index, session_date=DAY, projected_schema=schema)
    dashboard._session_projection_sha256.cache_clear()
    read = dashboard._open_session_projection
    reads = []

    def counted(path, *args):
        reads.append(path)
        return read(path, *args)

    monkeypatch.setattr(dashboard, "_open_session_projection", counted)

    def validate(current):
        return dashboard._validated_projected_ledger_session_file(
            source, index=current, session_date=DAY, projected_schema=schema, load_body=False)

    verified = validate(index)
    assert verified is not None and verified.body is None and verified.rows == 1
    assert validate(index) == verified
    paper_journal.append_paper_journal(source, b'{"session_date":"2026-09-25","quantity":42}\n')
    newer = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert validate(newer) == verified
    assert reads == [verified.path]  # new session and visitor do not rehash the old shard

    before = verified.path.stat()
    with verified.path.open("r+b") as stream:
        stream.write(b"bad!")
    os.utime(verified.path, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert verified.path.stat().st_ino == before.st_ino
    assert verified.path.stat().st_size == before.st_size
    assert validate(newer) is None
    assert reads == [verified.path, verified.path]


def test_delta_index_and_summary_verify_only_the_needed_chain_once(tmp_path, monkeypatch):
    from stockagent.live import paper_journal

    source = tmp_path / "orders.jsonl"
    row = b'{"session_date":"2026-09-24","market":"m","quantity":1000}\n'
    source.write_bytes(row)
    paper_journal.publish_snapshot(source, operation="seed")
    for _ in range(6):
        paper_journal.append_paper_journal(source, row)
    before = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert dashboard._line_count(source) == 7
    paper_journal.append_paper_journal(source, row)

    read = paper_journal._read_node
    calls = []

    def counted(directory, reference):
        calls.append(reference["sha256"])
        return read(directory, reference)

    monkeypatch.setattr(paper_journal, "_read_node", counted)
    after = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert calls == [after.journal_head, before.journal_head]
    assert after.lineage == before.lineage
    calls.clear()
    assert dashboard._line_count(source) == 8
    assert not calls  # the exact accepted head and full counted generation already match


def test_closed_signal_shard_maintenance_rebuilds_only_unverified_days(tmp_path, monkeypatch):
    from scripts import benchmark_tw_day_trade_signal_page as benchmark

    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    source = tmp_path / "signals.jsonl"
    next_day = "2026-09-25"
    _write_rows(source, [{"session_date": DAY, "market": "m", "symbol": "2330"},
                         {"session_date": next_day, "market": "m", "symbol": "0050"}])
    index = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert dashboard._materialize_projected_ledger_session_bounded(
        source, index=index, session_date=DAY, projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES)
    receipt = tmp_path / "receipt.json"
    assert benchmark._verify_or_rebuild_closed_shards(
        source, start_date=DAY, end_date=next_day, receipt=receipt)
    result = json.loads(receipt.read_bytes())
    assert result["status"] == "complete" and result["scope_current"] is True
    assert result["expected"] == 2
    assert [result["days"][day]["status"] for day in (DAY, next_day)] == ["reused_verified", "rebuilt_verified"]
    assert all(item["rows"] == 1 for item in result["days"].values())


def test_empty_session_cold_index_rejects_ctime_only_rewrite(tmp_path, monkeypatch):
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    source = tmp_path / "fills.jsonl"
    _write_rows(source, [{"session_date": DAY, "market": "m", "quantity": 1000}])
    dashboard._ledger_session_index(source, recorded_at_fallback=False)
    before = source.stat()
    source.write_bytes(source.read_bytes().replace(DAY.encode(), b"2026-09-25"))
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    dashboard._LEDGER_SESSION_INDEX_CACHE.pop((source.resolve(), False), None)
    assert len(dashboard._rows_for_sessions(source, ["2026-09-25"], None)["2026-09-25"]) == 1


def test_verified_remount_reuses_exact_derived_shard_without_source_reparse(tmp_path, monkeypatch):
    cache=tmp_path/"cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR",str(cache))
    source=tmp_path/"signals.jsonl"
    row={"session_date":DAY,"market":"m","symbol":"2330","signal_id":"original","target_weight":0.2}
    _write_rows(source,[row])
    index=dashboard._ledger_session_index(source,recorded_at_fallback=False)
    schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES
    expected=dashboard._projected_ledger_session_frame(source,index=index,session_date=DAY,projected_schema=schema)
    assert expected is not None
    index_path=dashboard._persistent_ledger_index_path(source,recorded_at_fallback=False)
    prior=json.loads(index_path.read_bytes())
    prior["device"]+=256
    index_path.write_text(json.dumps(prior))
    receipt_path=dashboard._detail_session_projection_root(source,schema)/f"{DAY}.json"
    receipt=json.loads(receipt_path.read_bytes())
    receipt["source_identity"][0]=prior["device"]
    receipt_path.write_text(json.dumps(receipt))
    dashboard._LEDGER_SESSION_INDEX_CACHE.clear()
    restored=dashboard._ledger_session_index(source,recorded_at_fallback=False)
    assert restored.lineage==index.lineage and restored.device!=prior["device"]
    monkeypatch.setattr(dashboard,"_columnar_ledger_frame",lambda *_a,**_k:pytest.fail("must not parse the proven old session again"))
    actual=dashboard._projected_ledger_session_frame(source,index=restored,session_date=DAY,projected_schema=schema)
    assert actual.equals(expected)
    # Same inode is NOT proof when a correction forces a new source lineage.
    _write_rows(source,[{**row,"target_weight":0.3}])
    dashboard._LEDGER_SESSION_INDEX_CACHE.clear()
    corrected=dashboard._ledger_session_index(source,recorded_at_fallback=False)
    assert corrected.lineage!=index.lineage
    assert dashboard._validated_projected_ledger_session_file(source,index=corrected,session_date=DAY,projected_schema=schema) is None


def test_batched_index_keeps_byte_spans_and_waits_for_incomplete_tail(tmp_path, monkeypatch):
    import hashlib

    source = tmp_path / "signals.jsonl"
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    # A conflicting nested date, a blank CRLF, and a partially written SCAN
    # tail must follow the same legacy date and byte-addressing semantics.
    first = b'{"session_date": "2026-11-27", "nested":{"session_date":"2026-11-26"}}\n'
    blank = b'\r\n'
    second = b'{"session_date":"2026-11-30"}\n'
    last = b'{"session_date":"2026-11-27"}\n'
    prefix = first + blank + second
    source.write_bytes(prefix + last[:-1])
    cached = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert cached.scanned_offset == len(prefix)
    assert cached.prefix_sha256 == hashlib.sha256(prefix).hexdigest()
    assert cached.spans == {'2026-11-27': [(0, len(first))],
                            '2026-11-30': [(len(first + blank), len(prefix))]}
    with source.open('ab') as output:
        output.write(b'\n')
    complete = dashboard._ledger_session_index(source, recorded_at_fallback=False)
    assert complete.scanned_offset == len(prefix + last)
    assert complete.prefix_sha256 == hashlib.sha256(prefix + last).hexdigest()
    assert complete.spans['2026-11-27'] == [(0, len(first)), (len(prefix), len(prefix + last))]


def test_projection_prefetch_preserves_order_and_releases_lease_after_reader_failure(monkeypatch):
    def batches(_handle, start, end, **kwargs):
        if start == 4:
            raise OSError('fenced source replaced')
        yield bytes([start, end])

    monkeypatch.setattr(dashboard, '_ledger_span_batches', batches)
    with pytest.raises(OSError, match='fenced source replaced'):
        with dashboard._prefetch_projection_batches(None, [(1, 2), (4, 5)]) as observed:
            assert next(observed) == bytes([1, 2])
            next(observed)
    with dashboard._prefetch_projection_batches(None, [(3, 4), (1, 2)]) as observed:
        assert list(observed) == [bytes([3, 4]), bytes([1, 2])]


def test_nontrade_settlement_public_projection_has_no_source_path_or_fake_exit():
    from stockagent.live.public_dashboards import sanitize_tw_positions

    position = {"market": "m", "symbol": "2330", "session_date": DAY, "signed_shares": 0,
        "status": "nontrade_book_settled", "realized_net_pnl_twd": 120.,
        "nontrade_settlement": {"contract": "last_observed_trade_nonexecution_book_settlement_v1",
            "quantity": 1000, "accounting_at": f"{DAY}T13:30:00+08:00",
            "reference": {"reference_observed_at": f"{DAY}T12:59:20+08:00", "source_path": "/private/source",
                          "reference_price": 999.},
            "assumed_exit_fee_and_tax_twd": 5., "net_pnl_twd": 80.,
            "reference_before_simulated_entry": False, "simulated_fill": False,
            "broker_fill": False, "exchange_fill": False}}
    safe = dashboard._safe_position(position)
    assert safe["execution_realized_net_pnl_twd"] == 40.
    assert safe["nontrade_settlement_net_pnl_twd"] == 80.
    assert "exit_at" not in safe and "exit_price" not in safe
    public = sanitize_tw_positions({"simulation_only": True, "production_order_possible": False, "rows": [safe]})
    row = public["rows"][0]
    assert row["nontrade_settlement_shares"] == 1000
    assert row["nontrade_reference_observed_at"] == f"{DAY}T12:59:20+08:00"
    assert "/private/source" not in str(public) and "999.0" not in str(public)


def test_recovered_exit_disclosure_preserves_original_entry_and_scrubs_internal_context():
    from stockagent.live.public_dashboards import sanitize_tw_positions, sanitize_tw_signals

    position = {"market": "m", "symbol": "2330", "session_date": DAY,
        "entry_at": f"{DAY}T09:00:11+08:00", "entry_price": 100.,
        "exit_at": f"{DAY}T13:30:00+08:00", "exit_price": 101.,
        "status": "closed", "signed_shares": 0, "simulation_replay": False,
        "historical_execution_continuation": {
            "contract": "post_interruption_retained_inventory_minute_replay_v1",
            "session_date": DAY, "completed_after": f"{DAY}T10:01:40+08:00",
            "reconstructed_at": f"{DAY}T23:00:01.123456+08:00",
            "simulation_only": True, "broker_orders": False, "original_entries_unchanged": True,
            "source_path": "/private/source", "original_signal_id": "secret-internal-id"}}
    safe = dashboard._safe_position(position)
    assert safe["simulation_replay"] is False
    assert safe["entry_at"] == position["entry_at"] and safe["entry_price"] == 100.
    assert safe["exit_at"] == position["exit_at"] and safe["exit_simulation_replay"] is True
    assert safe["exit_reconstructed_at"] == f"{DAY}T23:00:01.123456+08:00"
    valuation = dashboard._signal_valuation_position(position)
    assert valuation["exit_simulation_replay"] is True
    assert valuation["exit_reconstructed_at"] == safe["exit_reconstructed_at"]
    # A recovery context inherited from the mode cannot relabel a cohort
    # that had already closed before the retained-inventory boundary.
    assert "exit_simulation_replay" not in dashboard._safe_position({**position,
        "exit_at": f"{DAY}T09:30:00+08:00"})
    envelope = {"simulation_only": True, "production_order_possible": False, "rows": [safe]}
    public = sanitize_tw_positions(envelope)
    nested = sanitize_tw_signals({**envelope, "rows": [{"market": "m", "symbol": "2330", "position": safe}]})
    for result, row in ((public, public["rows"][0]), (nested, nested["rows"][0]["position"])):
        assert row["exit_simulation_replay"] is True and row["simulation_replay"] is False
        assert row["recovery_original_entries_unchanged"] is True
        assert "/private/source" not in str(result) and "secret-internal-id" not in str(result)


@pytest.mark.parametrize("change", [
    {"session_date": "2026-09-23"}, {"broker_orders": True}, {"original_entries_unchanged": False},
    {"reconstructed_at": "2026-09-24T23:00:01"}, {"reconstructed_at": "invalid"},
    {"reconstructed_at": "2026-09-24T09:00:00+08:00"}, {"contract": "unknown"},
])
def test_recovery_disclosure_requires_matching_scoped_paper_context(change):
    context = {"contract": "post_interruption_retained_inventory_minute_replay_v1",
        "session_date": DAY, "completed_after": f"{DAY}T10:01:40+08:00",
        "reconstructed_at": f"{DAY}T23:00:01+08:00", "simulation_only": True,
        "broker_orders": False, "original_entries_unchanged": True, **change}
    safe = dashboard._safe_position({"session_date": DAY, "exit_at": f"{DAY}T13:30:00+08:00",
                                    "historical_execution_continuation": context})
    assert "exit_simulation_replay" not in safe and "historical_execution_continuation" not in safe


def test_history_uses_pinned_header_without_rereading_replaced_state(tmp_path, monkeypatch):
    original = dashboard._object

    def read(path, **kwargs):
        if path == tmp_path / "state.json":
            pytest.fail("the committed history header must not race a later state rename")
        return original(path, **kwargs)

    monkeypatch.setattr(dashboard, "_object", read)
    result = dashboard.build_dashboard_history_snapshot(state_dir=tmp_path,
        _committed_history_state={"product": "tw_day_trade", "enabled_markets": ["one"]},
        use_memory_cache=False, use_persistent_cache=False, use_session_projection=False)
    assert result["returned_points"] == 0


def test_feature_summary_fences_racing_cache(tmp_path, monkeypatch):
    source = tmp_path / "summary.json"
    source.write_text(json.dumps({
        "weights": list(range(1000)),
        "source_publication_contract": {"research_only": True},
        "model_explanation": {"all_feature_drivers": [{"feature": "open", "weighted_abs_value": 1}]},
    }))
    monkeypatch.setattr(dashboard, "_SIGNAL_FEATURE_SUMMARY_CACHE", {})
    original = dashboard._object

    def race(path):
        result = original(path)
        source.write_text(source.read_text().replace('"weighted_abs_value": 1', '"weighted_abs_value": 2'))
        return result

    monkeypatch.setattr(dashboard, "_object", race)
    first = dashboard._read_signal_feature_record(source)
    assert first == {"drivers": [{"feature": "open", "weighted_abs_value": 1}], "research_only": True}
    assert not dashboard._SIGNAL_FEATURE_SUMMARY_CACHE
    monkeypatch.setattr(dashboard, "_object", original)
    assert dashboard._read_signal_feature_record(source)["drivers"][0]["weighted_abs_value"] == 2
    assert len(dashboard._SIGNAL_FEATURE_SUMMARY_CACHE) == 1


def test_feature_summary_retains_canonical_manifest_validation_and_no_parent_cache(tmp_path, monkeypatch):
    source = tmp_path / "summary.json"
    source.write_text('{"paper_mode_\\u0073napshot":null}')
    monkeypatch.setattr(dashboard, "_SIGNAL_FEATURE_SUMMARY_CACHE", {})
    calls = []

    def canonical(path):
        calls.append(path)
        return {"model_explanation": {"top_feature_drivers": [{"feature": "open"}]}}

    monkeypatch.setattr(dashboard, "_object", canonical)
    assert dashboard._read_signal_feature_record(source)["drivers"] == [{"feature": "open", "weighted_abs_value": 0}]
    dashboard._read_signal_feature_record(source)
    assert calls == [source, source]
    assert not dashboard._SIGNAL_FEATURE_SUMMARY_CACHE


@pytest.mark.parametrize("hour", [2, 8, 12])
def test_preopen_uses_selected_session_without_backdating_observation(tmp_path, hour):
    session = "2026-10-30"
    observed = datetime(2026, 10, 31, hour, tzinfo=TAIPEI)
    stamp = f"{session}T08:30:00+08:00"
    preopen = tmp_path / "discord.json"
    preopen.write_text(json.dumps({"updated_at": stamp, "markets": {
        "m": {"status": "ready", "completed_at": stamp},
    }}))
    result = dashboard._preopen_progress(
        path=preopen, modes=[{"market": "m"}], observed=observed, session_date=session,
    )
    assert result["status"] == "ready"
    assert result["session_date"] == session
    assert result["source_age_seconds"] == (observed - datetime.fromisoformat(stamp)).total_seconds()
    assert result["markets"][0]["final_arm_current_process_required"] is False

    simulation = tmp_path / "simulation.json"
    simulation.write_text(json.dumps({"session_date": session, "status": "ready", "components": {
        "eligibility": {"status": "ready"}, "shioaji_quote": {"status": "ready"},
    }}))
    assert dashboard._simulation_preopen_progress(
        path=simulation, observed=observed, session_date=session,
    )["ready"] is True
    # Previous-session readiness must never admit the next trading session.
    assert dashboard._simulation_preopen_progress(
        path=simulation, observed=observed, session_date="2026-11-02",
    )["ready"] is False
    assert dashboard._preopen_progress(
        path=preopen, modes=[{"market": "m"}], observed=observed, session_date="2026-11-02",
    )["status"] == "pending"


def _write_rows(path: Path, rows: list[dict]) -> None:
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))


@pytest.fixture
def fragmented_accounts(tmp_path, monkeypatch):
    now = datetime(2026, 9, 27, 8, tzinfo=TAIPEI)
    active = ["tw_day_trade_a", "tw_day_trade_b"]
    modes = {
        market: {
            "market": market,
            "label": market,
            "session_date": DAY,
            "checkpoint_ready": True,
            "initial_capital_twd": 10_000_000,
            "total_equity_twd": 10_000_000 + ordinal * 100_000,
            "target_symbol_count": 1,
            "positions": {},
        }
        for ordinal, market in enumerate([*active, "retired"], 1)
    }
    (tmp_path / "state.json").write_text(json.dumps({
        "enabled_markets": active, "modes": modes,
    }))
    (tmp_path / "status.json").write_text(json.dumps({
        "updated_at": now.isoformat(), "health": "active",
    }))
    signals, events, marks = [], [], []
    opening = datetime.fromisoformat(f"{DAY}T09:00:00+08:00")
    for market, mode in modes.items():
        # Each imported account has a complete date block; the same date can
        # therefore occur in several disjoint spans in every shared ledger.
        separator = {"market": market, "session_date": "2026-09-23"}
        signals.append(separator)
        events.append(separator)
        marks.append(separator)
        signals.append({
            "market": market, "session_date": DAY, "symbol": "2330",
            "signal_id": market, "target_weight": 0.1, "status": "ready",
        })
        events.append({
            "market": market, "session_date": DAY,
            "recorded_at": opening.isoformat(), "event": "signal_registered",
            "signal_id": market, "counts": {"ready": 1},
            "entry_fill_count": 1, "entry_requested_shares": 1000,
            "entry_filled_shares": 1000, "entry_unfilled_shares": 0,
            "entry_fill_outcome": "filled",
        })
        for minute in range(1, 271):
            marks.append({
                "market": market, "session_date": DAY,
                "minute": (opening + timedelta(minutes=minute)).isoformat(),
                "initial_capital_twd": mode["initial_capital_twd"],
                "total_equity_twd": mode["total_equity_twd"],
                "open_position_count": 0, "stale_position_count": 0,
            })
    for filename, rows in [("signals", signals), ("events", events), ("marks", marks)]:
        _write_rows(tmp_path / f"{filename}.jsonl", rows)
    monkeypatch.setattr(dashboard, "dashboard_session_clock", lambda *_a, **_k: {
        "display_session_date": DAY,
    })
    return tmp_path, now, active


def test_latest_signal_page_reads_all_imported_accounts(fragmented_accounts):
    root, _, active = fragmented_accounts
    page = dashboard.build_dashboard_signal_page(
        state_dir=root, start_date=DAY, end_date=DAY, limit=100,
    )
    assert page["total"] == len(active)
    assert {row["market"] for row in page["rows"]} == set(active)


@pytest.mark.parametrize("narrow", [False, True])
@pytest.mark.parametrize("has_book", [False, True])
@pytest.mark.parametrize("latest", [False, True])
@pytest.mark.parametrize("stream_full", [False, True])
def test_fragmented_signal_history_uses_complete_session_projections(
    fragmented_accounts, monkeypatch, narrow, has_book, latest, stream_full,
):
    root, _, active = fragmented_accounts
    cache = root / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    if stream_full:
        monkeypatch.setattr(dashboard, "_COLUMNAR_LEDGER_MAX_BYTES", 128)
    rows = [json.loads(line) for line in (root / "signals.jsonl").read_text().splitlines()]
    # Same-date/same-mode revisions must keep their original append order.
    for row in rows:
        row.update({"ask": 101, "bid": 100, "sizing_open_price": 100,
                    "filled_weight": 0.1, "reason": "paper_fill"})
        if row.get("signal_id"):
            row.update(ask=101, bid=100, sizing_open_price=100,
                       filled_shares=1000, requested_shares=1000, execution_price=101)
    rows.append({**next(row for row in rows if row.get("signal_id") == active[0]),
                 "signal_id": "later-revision", "target_weight": -0.2})
    if not has_book:
        for row in rows:
            row.pop("ask", None)
            row.pop("bid", None)
    _write_rows(root / "signals.jsonl", rows)
    before = (root / "signals.jsonl").read_bytes()
    request = dict(state_dir=root, start_date=DAY if latest else "2026-09-23", end_date=DAY, limit=100)
    expected = dashboard.build_dashboard_signal_page(**request, maximum_scan_rows=1000)
    dashboard._SIGNAL_PAGE_CACHE.clear()
    dashboard._SIGNAL_RANGE_SUMMARY_CACHE.clear()
    actual = dashboard.build_dashboard_signal_page(
        **request, maximum_scan_rows=1, _allow_narrow_projection=False,
    )
    assert actual["scan_limit_reached"] is False
    for key in ("total", "rows", "direction_summary", "opening_execution_audit"):
        assert actual[key] == expected[key]
    assert actual["source_rows_scanned"] == sum(
        not latest or row["session_date"] == DAY for row in rows
    )
    # Once the immutable per-day shards exist, both readers must reuse them,
    # even if an imported account split every day into multiple file spans.
    dashboard._SIGNAL_PAGE_CACHE.clear()
    dashboard._SIGNAL_RANGE_SUMMARY_CACHE.clear()
    monkeypatch.setattr(dashboard, "_columnar_ledger_frame",
                        lambda *_a, **_k: pytest.fail("must reuse complete session shards"))
    monkeypatch.setattr(dashboard, "_rows_for_sessions",
                        lambda *_a, **_k: pytest.fail("must not use capped raw history"))
    monkeypatch.setattr(dashboard, "_latest_contiguous_session_rows",
                        lambda *_a, **_k: pytest.fail("latest signals must not use capped raw rows"))
    reused = dashboard.build_dashboard_signal_page(
        **request, maximum_scan_rows=1, _allow_narrow_projection=narrow,
    )
    assert reused == actual
    assert (root / "signals.jsonl").read_bytes() == before


@pytest.mark.parametrize("change", ["enabled_markets", "committed_repair"])
def test_range_summary_cache_tracks_the_actual_signal_filter_scope(fragmented_accounts, monkeypatch, change):
    root, _, active = fragmented_accounts
    cache = root / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    rows = [json.loads(line) for line in (root / "signals.jsonl").read_text().splitlines()]
    for row in rows:
        row.update(filled_shares=0, requested_shares=1000, execution_price=100,
                   sizing_open_price=100, filled_weight=0, reason="test")
    _write_rows(root / "signals.jsonl", rows)
    request = dict(state_dir=root, start_date="2026-09-23", end_date=DAY, limit=100)
    initial = dashboard.build_dashboard_signal_page(**request)
    assert dashboard._SIGNAL_RANGE_SUMMARY_CACHE
    state_path = root / "state.json"
    state = json.loads(state_path.read_text())
    if change == "enabled_markets":
        state["enabled_markets"] = active[:1]
    else:
        original = active[0]
        repaired = original + ":minute-repair:approved"
        state["modes"][original].update(
            signal_id=repaired, processed_signal_ids=[original, repaired], simulation_replay=True,
            opening_repair={"contract": "never_filled_original_signal_append_only_minute_repair_v2",
                            "original_signal_id": original, "simulation_only": True,
                            "original_weights_preserved": True})
    state_path.write_text(json.dumps(state))
    # Neither case changed the signal source, range, capitals or filters passed
    # as arguments. The effective state-owned filter is nevertheless different.
    actual = dashboard.build_dashboard_signal_page(**request)
    dashboard._SIGNAL_PAGE_CACHE.clear()
    dashboard._SIGNAL_RANGE_SUMMARY_CACHE.clear()
    independent = dashboard.build_dashboard_signal_page(**request)
    assert independent["total"] < initial["total"]
    assert actual == independent


@pytest.mark.parametrize("latest", [False, True])
def test_signal_page_rejects_ctime_only_history_rewrites(fragmented_accounts, monkeypatch, latest):
    root, _, _ = fragmented_accounts
    cache = root / "cache"
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    source = root / "signals.jsonl"
    request = dict(state_dir=root, start_date=DAY if latest else "2026-09-23", end_date=DAY, limit=100)
    initial = dashboard.build_dashboard_signal_page(**request)
    assert all(row["target_weight"] == 0.1 for row in initial["rows"] if row.get("signal_id"))
    before = source.stat()
    source.write_bytes(source.read_bytes().replace(b'"target_weight": 0.1', b'"target_weight": 0.2'))
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert source.stat().st_ctime_ns != before.st_ctime_ns
    actual = dashboard.build_dashboard_signal_page(**request)
    assert all(row["target_weight"] == 0.2 for row in actual["rows"] if row.get("signal_id"))
    assert actual["direction_summary"]["target"]["long_gross"] == pytest.approx(0.4)


@pytest.mark.parametrize("persistent", [False, True])
@pytest.mark.parametrize("filename", ["orders.jsonl", "fills.jsonl"])
def test_order_fill_page_rejects_ctime_only_history_rewrites(fragmented_accounts, monkeypatch, persistent, filename):
    root, _, active = fragmented_accounts
    if persistent:
        cache = root / "cache"
        cache.mkdir()
        monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    else:
        monkeypatch.delenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    source = root / filename
    _write_rows(source, [{"session_date": DAY, "market": active[0], "symbol": "2330",
                          "recorded_at": f"{DAY}T09:00:00+08:00", "price": 100.0,
                          "quantity": 1000, "status": "filled"}])
    request = dict(state_dir=root, session_date=DAY, limit=100)
    assert dashboard.build_dashboard_event_page(**request)["rows"][0]["price"] == 100.0
    before = source.stat()
    source.write_bytes(source.read_bytes().replace(b'"price": 100.0', b'"price": 200.0'))
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    page = dashboard.build_dashboard_event_page(**request)
    assert page["total"] == 1 and page["rows"][0]["price"] == 200.0


@pytest.mark.parametrize("filename", ["orders.jsonl", "fills.jsonl"])
def test_persistent_detail_reuses_verified_append_but_not_rewrite_plus_growth(tmp_path, monkeypatch, filename):
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    path = tmp_path / filename
    first_row = {"session_date": DAY, "market": "one", "symbol": "2330", "price": 100.0}
    _write_rows(path, [first_row])
    schema = dashboard._EVENT_PAGE_COLUMN_TYPES
    first_index = dashboard._ledger_session_index(path, recorded_at_fallback=False)
    first = dashboard._projected_ledger_session_frame(path, index=first_index, session_date=DAY, projected_schema=schema)
    assert first["price"].to_list() == [100.0]
    shard = dashboard._detail_session_projection_root(path, schema) / f"{DAY}.parquet"
    original = dashboard.metadata_signature(shard.stat())
    with path.open("a") as stream:
        stream.write(json.dumps({**first_row, "session_date": "2026-09-25"}) + "\n")
    appended = dashboard._ledger_session_index(path, recorded_at_fallback=False)
    assert appended.lineage == first_index.lineage
    assert dashboard._projected_ledger_session_frame(path, index=appended, session_date=DAY, projected_schema=schema)["price"].to_list() == [100.0]
    assert dashboard.metadata_signature(shard.stat()) == original
    dashboard._LEDGER_SESSION_INDEX_CACHE.pop((path.resolve(), False), None)
    cold_index = dashboard._ledger_session_index(path, recorded_at_fallback=False)
    assert cold_index.lineage == appended.lineage
    assert dashboard._projected_ledger_session_frame(path, index=cold_index, session_date=DAY, projected_schema=schema)["price"].to_list() == [100.0]
    assert dashboard.metadata_signature(shard.stat()) == original
    path.write_bytes(path.read_bytes().replace(b'"price": 100.0', b'"price": 200.0') +
                     (json.dumps({**first_row, "session_date": "2026-09-28"}) + "\n").encode())
    changed = dashboard._ledger_session_index(path, recorded_at_fallback=False)
    assert changed.lineage != appended.lineage
    assert dashboard._projected_ledger_session_frame(path, index=changed, session_date=DAY, projected_schema=schema)["price"].to_list() == [200.0]


def test_detail_projection_rejects_rewrite_during_build(tmp_path, monkeypatch):
    cache = tmp_path / "cache"
    cache.mkdir()
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    path = tmp_path / "orders.jsonl"
    _write_rows(path, [{"session_date": DAY, "price": 100.0}])
    index = dashboard._ledger_session_index(path, recorded_at_fallback=False)
    original = dashboard._columnar_ledger_frame
    def race(*args, **kwargs):
        result = original(*args, **kwargs)
        path.write_bytes(path.read_bytes().replace(b'"price": 100.0', b'"price": 200.0'))
        return result
    monkeypatch.setattr(dashboard, "_columnar_ledger_frame", race)
    assert dashboard._projected_ledger_session_frame(path, index=index, session_date=DAY,
                                                    projected_schema=dashboard._EVENT_PAGE_COLUMN_TYPES) is None


@pytest.mark.parametrize("reader", [dashboard._tail_for_session, dashboard._latest_contiguous_session_rows])
def test_bounded_session_caches_reject_ctime_only_rewrites(tmp_path, reader):
    source = tmp_path / "signals.jsonl"
    _write_rows(source, [{"session_date": DAY, "i": 1}])

    def read():
        if reader is dashboard._tail_for_session:
            return reader(source, 10, DAY)
        return reader(source, DAY, 10)

    assert read()[0]["i"] == 1
    before = source.stat()
    source.write_bytes(source.read_bytes().replace(b'"i": 1', b'"i": 2'))
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert read()[0]["i"] == 2


@pytest.mark.parametrize("latest,private_features", [(True, True), (False, True), (True, False)])
def test_committed_scoped_repair_view_keeps_complete_new_signal_and_original_audit(
    fragmented_accounts, latest, private_features, monkeypatch,
):
    root, _, active = fragmented_accounts
    market = active[0]
    original_id = market
    repaired_id = original_id + ":minute-repair:approved"
    state = json.loads((root / "state.json").read_text())
    mode = state["modes"][market]
    mode.update(signal_id=repaired_id, processed_signal_ids=[original_id, repaired_id], simulation_replay=True,
                opening_repair={"contract": "never_filled_original_signal_append_only_minute_repair_v2",
                                "original_signal_id": original_id, "simulation_only": True,
                                "original_weights_preserved": True})
    (root / "state.json").write_text(json.dumps(state))
    summary = root / "summary.json"
    summary.write_text(json.dumps({"source_publication_contract": {
        "feature_proxy_publication_allowed": not private_features, "research_only": True,
        "historical_point_in_time_proven": False}, "model_explanation": {"top_feature_drivers": []}}))
    rows = [json.loads(line) for line in (root / "signals.jsonl").read_text().splitlines()]
    old = next(row for row in rows if row.get("signal_id") == original_id)
    old.update(ask=10, bid=9, execution_price=10, filled_shares=0, filled_weight=0,
               requested_shares=1000, reason="quote_not_after_signal", status="blocked", sizing_open_price=10)
    rows.append({**old, "signal_id": repaired_id, "status": "ready", "filled_shares": 1000,
                 "reason": "counterfactual_observed_09_01_minute_price_fill", "signal_source_path": str(summary)})
    _write_rows(root / "signals.jsonl", rows)
    original_bytes = (root / "signals.jsonl").read_bytes()
    monkeypatch.setattr(dashboard, "_COLUMNAR_LEDGER_MIN_BYTES", 1)
    page = dashboard.build_dashboard_signal_page(state_dir=root, start_date=DAY if latest else "2026-09-23",
                                                 end_date=DAY, mode=market, limit=100)
    current = [row for row in page["rows"] if row["session_date"] == DAY]
    assert [row["signal_id"] for row in current] == [repaired_id]
    assert current[0]["filled_shares"] == 1000
    if private_features:
        assert page["feature_drivers_by_signal"][repaired_id]["feature_proxy_publication_allowed"] is False
    assert (root / "signals.jsonl").read_bytes() == original_bytes
    other = dashboard.build_dashboard_signal_page(state_dir=root, session_date=DAY, mode=active[1], limit=100)
    assert other["total"] == 1 and other["rows"][0]["signal_id"] == active[1]


@pytest.mark.parametrize("invalid", ["not_processed", "unrelated_id", "unpreserved", "nonpaper", "wrong_contract"])
def test_uncommitted_or_unrelated_repair_cannot_hide_original_signal(invalid):
    mode = {"session_date": DAY, "signal_id": "original:minute-repair:accepted",
            "processed_signal_ids": ["original:minute-repair:accepted"], "simulation_replay": True,
            "opening_repair": {"contract": "never_filled_original_signal_append_only_minute_repair_v2",
                               "original_signal_id": "original", "simulation_only": True,
                               "original_weights_preserved": True}}
    if invalid == "not_processed":
        mode["processed_signal_ids"] = []
    elif invalid == "unrelated_id":
        mode["signal_id"] = "unrelated"
    elif invalid == "unpreserved":
        mode["opening_repair"]["original_weights_preserved"] = False
    elif invalid == "nonpaper":
        mode["opening_repair"]["simulation_only"] = False
    else:
        mode["opening_repair"]["contract"] = "candidate_not_applied"
    assert not dashboard._committed_scoped_repair_superseded_signals({"modes": {"m": mode}})


def test_signal_page_cache_invalidates_committed_repair_view(fragmented_accounts):
    root, _, active = fragmented_accounts
    market = active[0]
    state = json.loads((root / "state.json").read_text())
    mode = state["modes"][market]
    repaired_id = market + ":minute-repair:accepted"
    mode.update(signal_id=repaired_id, simulation_replay=True, processed_signal_ids=[market, repaired_id])
    rows = [json.loads(line) for line in (root / "signals.jsonl").read_text().splitlines()]
    old = next(row for row in rows if row.get("signal_id") == market)
    rows.append({**old, "signal_id": repaired_id})
    _write_rows(root / "signals.jsonl", rows)
    (root / "state.json").write_text(json.dumps(state))
    args = dict(state_dir=root, session_date=DAY, mode=market)
    assert dashboard.build_dashboard_signal_page(**args)["total"] == 2
    mode["opening_repair"] = {"contract": "never_filled_original_signal_append_only_minute_repair_v2",
                              "original_signal_id": market, "simulation_only": True,
                              "original_weights_preserved": True}
    (root / "state.json").write_text(json.dumps(state))
    accepted = dashboard.build_dashboard_signal_page(**args)
    assert accepted["total"] == 1 and accepted["rows"][0]["signal_id"] == repaired_id


@pytest.mark.parametrize("compact", [True, False])
def test_status_aggregates_complete_session_before_limiting_response(
    fragmented_accounts, compact,
):
    root, now, active = fragmented_accounts
    snapshot = dashboard.build_dashboard_snapshot(
        state_dir=root, now=now, session_date=DAY,
        maximum_event_rows=1, maximum_mark_rows=1,
        include_ledger_session_dates=not compact,
    )
    assert snapshot["execution_records"]["executed_count"] == len(active)
    assert snapshot["execution_records"]["all_modes_filled"] is True
    for mode in snapshot["modes"]:
        assert mode["engine_status"] == "historical_session_complete"
        assert mode["total_equity_twd"] > mode["initial_capital_twd"]
        assert mode["last_mark_at"][:16] == f"{DAY}T13:30"
    progress = snapshot["session_progress"]
    assert progress["observed_mode_minutes"] == 270 * len(active)
    assert progress["expected_mode_minutes"] == 270 * len(active)
    assert progress["mark_progress_ratio"] == 1.0
    assert len(snapshot["marks"]) == len(snapshot["events"]) == 1
    assert snapshot["payload_window"]["marks"] == 1
    assert snapshot["payload_window"]["events"] == 1


@pytest.mark.parametrize("damage", [b"\x00\x00{\"event\":\"revision\"}\n", b"\xff\n", b"{broken}\n"])
def test_corrupt_opening_diagnostic_degrades_only_the_telemetry_view(
    fragmented_accounts, damage,
):
    root, now, active = fragmented_accounts
    path = root / "opening_signal_latency.jsonl"
    valid = json.dumps({
        "source": "discord_scheduled_signal", "status": "ready",
        "session_date": DAY, "market": active[0], "signal_id": "a",
        "gate_at": f"{DAY}T09:00:00+08:00",
        "signal_started_at": f"{DAY}T09:00:00+08:00",
        "signal_ready_at": f"{DAY}T09:00:00.1+08:00",
    }).encode() + b"\n"
    raw = valid + damage
    path.write_bytes(raw)
    snapshot = dashboard.build_dashboard_snapshot(
        state_dir=root, now=now, session_date=DAY, include_ledger_session_dates=False,
    )
    latency = snapshot["opening_signal_latency"]
    assert latency["integrity"] == {
        "state": "partial_corrupt", "scope": "last_physical_lines",
        "maximum_lines": 10000, "malformed_lines": 1,
    }
    assert latency["observed_mode_count"] == 1
    assert latency["first_signal_goal_met"] is None
    assert latency["all_modes_goal_met"] is None
    assert latency["final_ledger_ms"] is None
    assert latency["replay_without_live_measurement"] is None
    assert all(not row["complete"] and row["all_modes_goal_met"] is None
               for row in latency["trend"])
    assert snapshot["health"] == "degraded"
    assert any(issue["code"] == "opening_signal_telemetry_corrupt"
               for issue in snapshot["operational_issues"])
    assert snapshot["execution_records"]["all_modes_filled"] is True
    assert path.read_bytes() == raw
    with pytest.raises((ValueError, UnicodeDecodeError)):
        dashboard._tail(path, 10000, row_decoder=dashboard._decode_opening_latency_row)


def test_corrupt_telemetry_never_masks_corrupt_financial_state(fragmented_accounts):
    root, now, _ = fragmented_accounts
    (root / "opening_signal_latency.jsonl").write_bytes(b"\x00{}\n")
    (root / "state.json").write_bytes(b"{broken}")
    with pytest.raises(json.JSONDecodeError):
        dashboard.build_dashboard_snapshot(state_dir=root, now=now, session_date=DAY)


def test_latest_session_reader_extends_index_after_backfill(tmp_path):
    path = tmp_path / "signals.jsonl"
    _write_rows(path, [{"session_date": DAY, "symbol": "2330"}])
    assert [r["symbol"] for r in dashboard._latest_contiguous_session_rows(
        path, DAY, 100,
    )] == ["2330"]
    with path.open("a") as handle:
        handle.write(json.dumps({"session_date": "2026-09-23"}) + "\n")
        handle.write(json.dumps({"session_date": DAY, "symbol": "2317"}) + "\n")
    assert [r["symbol"] for r in dashboard._latest_contiguous_session_rows(
        path, DAY, 100,
    )] == ["2330", "2317"]


@pytest.mark.parametrize("state_day,signal_id,use_committed", [
    (DAY, "tw_day_trade_a", True),
    ("2026-09-23", "tw_day_trade_a", False),
    (DAY, "other-signal", False),
])
def test_historical_view_keeps_only_matching_committed_completion(
    fragmented_accounts, state_day, signal_id, use_committed,
):
    root, now, _ = fragmented_accounts
    state = json.loads((root / "state.json").read_text())
    state["modes"]["tw_day_trade_a"].update({
        "session_date": state_day, "signal_id": signal_id,
        "entry_completed_at": f"{DAY}T09:02:00+08:00",
        "entry_fill_count": 2, "entry_fill_outcome": "partial",
        "entry_requested_shares": 3000, "entry_filled_shares": 2000,
        "entry_unfilled_shares": 1000,
        "capital_sizing_basis": "session_start_account_nav",
    })
    (root / "state.json").write_text(json.dumps(state))
    snapshot = dashboard.build_dashboard_snapshot(
        state_dir=root, now=now, session_date=DAY, include_ledger_session_dates=False,
    )
    mode = next(row for row in snapshot["modes"] if row["market"] == "tw_day_trade_a")
    assert mode["entry_filled_shares"] == (2000 if use_committed else 1000)
    assert mode["today_execution_outcome"] == ("partial" if use_committed else "filled")
    if use_committed:
        assert mode["account_performance"]["capital_sizing_basis"] == "session_start_account_nav"


def test_inventory_mismatch_explains_only_confirmed_paper_exits_at_exact_clock():
    from copy import deepcopy
    stamp=f"{DAY}T13:30:00+08:00"
    mark={"session_date":DAY,"minute":stamp,"open_position_count":2,"valuation_stale":True}
    ledger={"session_date":DAY,"signal_id":"a","open_position_count":1,
            "last_mark_at":"2026-12-18T23:59:00+08:00",
            "positions":{"1":{"signed_shares":1000},"2":{
                "signed_shares":0,"exit_reason":"13_30_unlimited_close_paper_settlement",
                "terminal_close_receipt":{"broker_fill":False},"exit_at":stamp}}}
    old = deepcopy(ledger)
    show=dashboard._inventory_reconciliation
    params=dict(session=DAY,signal="a",revision=301)
    item=show(mark, ledger, **params)
    assert item["same_time_paper_exits"]==1 and item["count_difference_matches"] and item["mark_stale"]
    assert item["ledger_count"]==1 and item["mark_count"]==2 and ledger==old
    assert show(mark,dict(ledger,signal_id="b"),**params) is None
    assert show(mark,dict(ledger,open_position_count=0),**params) is None
    assert show(mark,dict(ledger,last_mark_at=DAY+"T12:00:00+08:00"),**params) is None
    assert show(mark,dict(ledger,last_mark_at=DAY+"T13:30:00"),**params) is None
    assert show(dict(mark,session_date="2026-12-18"),ledger,**params) is None
    assert show(mark,dict(ledger,session_date="2026-12-18"),**params) is None
    assert show(mark,ledger,**dict(params,revision=None)) is None
    for changes in [{"exit_at":DAY+"T13:30:00.000001+08:00"},
                    {"terminal_close_receipt":{"broker_fill":True}},{"exit_exchange_at":stamp},
                    {"terminal_close_receipt":None},{"exit_reason":"not_explained"}]:
        ledger=deepcopy(old)
        ledger["positions"]["2"].update(changes)
        note=show(mark,ledger,**params)
        assert note["same_time_paper_exits"]==0 and not note["count_difference_matches"]


def test_historical_session_cannot_borrow_manual_receipt_from_other_day(fragmented_accounts):
    root,now,active=fragmented_accounts
    state=json.loads((root/"state.json").read_bytes())
    state["modes"][active[0]]["manual_close_settlement"]={"session_date":"2026-09-23","settled_count":2,"broker_fill":False}
    (root/"state.json").write_text(json.dumps(state))
    view=dashboard.build_dashboard_snapshot(state_dir=root,now=now,session_date=DAY)
    mode=next(m for m in view["modes"] if m["market"]==active[0])
    assert mode["manual_close_settlement"] is None


def test_historical_costs_come_from_the_selected_mark(fragmented_accounts):
    root, now, active = fragmented_accounts
    path = root / "marks.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    for row in rows:
        if row.get("session_date") == DAY and row["market"] == active[0]:
            row.update(cumulative_carry_cost_twd=300, cumulative_corporate_action_net_twd=40)
    _write_rows(path, rows)
    snapshot = dashboard.build_dashboard_snapshot(state_dir=root, now=now, session_date=DAY)
    account = snapshot["modes"][0]["account_performance"]
    assert account["cumulative_carry_cost_twd"] == 300
    assert account["cumulative_corporate_action_net_twd"] == 40


@pytest.mark.parametrize("ledger_status", ["critical_prior_inventory_liquidation", "margin_carried_waiting_next_signal"])
def test_today_preserves_previous_open_inventory_without_copying_todays_execution(fragmented_accounts, ledger_status):
    root, _, (market, other) = fragmented_accounts
    today = "2026-09-25"
    state_path = root / "state.json"
    state = json.loads(state_path.read_text())
    state["modes"][market].update(engine_status=ledger_status, open_position_count=2,
                                  signal_id="prior-signal", entry_filled_shares=2000)
    state["modes"][other].update(session_date=today, open_position_count=0, engine_status="flat")
    state_path.write_text(json.dumps(state))
    now = datetime(2026, 9, 25, 9, 15, tzinfo=TAIPEI)

    projected = dashboard.build_dashboard_snapshot(state_dir=root, now=now, session_date=today)
    mode = next(m for m in projected["modes"] if m["market"] == market)
    assert mode["session_date"] == today
    assert mode["engine_status"] == ledger_status
    assert mode["retained_inventory"] == {"session_date": DAY, "engine_status": ledger_status, "open_position_count": 2}
    assert mode["signal_id"] is None and mode["entry_filled_shares"] == 0
    assert "retained_inventory" not in next(m for m in projected["modes"] if m["market"] == other)

    historical = dashboard.build_dashboard_snapshot(state_dir=root, now=now, session_date=DAY)
    mode = next(m for m in historical["modes"] if m["market"] == market)
    assert "retained_inventory" not in mode and mode["signal_id"] == market


@pytest.mark.parametrize("has_historical_value", [False, True])
def test_historical_nontrade_component_is_not_backdated_from_latest_account(fragmented_accounts, has_historical_value):
    root, now, active = fragmented_accounts
    state_path = root / "state.json"
    state = json.loads(state_path.read_text())
    state["modes"][active[0]].update(session_date="2026-09-25", cumulative_nontrade_settlement_net_pnl_twd=999.)
    state_path.write_text(json.dumps(state))
    mark_path = root / "marks.jsonl"
    rows = [json.loads(line) for line in mark_path.read_text().splitlines()]
    for row in rows:
        if row.get("session_date") == DAY and row["market"] == active[0] and has_historical_value:
            row["cumulative_nontrade_settlement_net_pnl_twd"] = 12.
    _write_rows(mark_path, rows)
    snapshot = dashboard.build_dashboard_snapshot(state_dir=root, now=now, session_date=DAY)
    mode = next(mode for mode in snapshot["modes"] if mode["market"] == active[0])
    assert mode["cumulative_nontrade_settlement_net_pnl_twd"] == (12. if has_historical_value else None)


@pytest.mark.parametrize("strict", [False, True])
def test_research_carry_presentation_never_weakens_strict_intraday(strict):
    mode = {
        "market": "tw_day_trade_a", "session_date": DAY, "open_position_count": 3,
        "account_performance": {"margin_carry_contract": dashboard.MARGIN_CARRY_CONTRACT},
        "intraday_contract": "flatten_same_day_adverse_limit_exception_only_v1" if strict else None,
    }
    issues = dashboard._operational_issues(
        modes=[mode], preopen={}, observed=datetime(2026, 9, 24, 14, tzinfo=TAIPEI),
    )
    assert issues[0]["code"] == ("intraday_residual_open" if strict else "research_margin_carry")
    assert issues[0]["severity"] == ("error" if strict else "warning")


@pytest.mark.parametrize("open_positions", [0, 12])
def test_latest_no_fill_warning_does_not_erase_prior_positions(open_positions):
    mode = {"market": "tw_day_trade_unit_mgda", "label": "MGDA",
            "session_date": DAY, "open_position_count": open_positions,
            "today_execution_outcome": "no_fill", "entry_unfilled_shares": 88000}
    issues = dashboard._operational_issues(
        modes=[mode], preopen={}, observed=datetime(2026, 9, 24, 11, tzinfo=TAIPEI),
    )
    issue = next(row for row in issues if row["code"] == "entry_no_fill")
    assert issue["severity"] == "error"
    assert "本次訊號尚無新增成交" in issue["detail"]
    assert "88,000 股" in issue["detail"]
    assert ("12 筆先前建立的未平模擬持倉" in issue["detail"]) is bool(open_positions)
    assert "沒有建立任何成交部位" not in issue["detail"]


def test_unavailable_price_band_does_not_claim_every_security_has_limits():
    mode = {"market": "m", "label": "模型", "session_date": DAY,
            "signal_reason_counts": {"price_limit_unavailable": 1}}
    issues = dashboard._operational_issues(
        modes=[mode], preopen={}, observed=datetime(2026, 9, 24, 11, tzinfo=TAIPEI),
    )
    issue = next(row for row in issues if row["code"] == "price_limit_unavailable")
    assert issue["severity"] == "error" and issue["count"] == 1
    assert "未提供或不適用" in issue["title"]
    assert "未取得可驗證" in issue["detail"] and "不適用漲跌幅限制" in issue["detail"]
    assert "TP／SL" in issue["detail"] and "未建立或增加該筆新持倉" in issue["detail"]
    assert "既有持倉不因此被移除" in issue["detail"]


@pytest.mark.parametrize("open_positions", [0, 9])
def test_divergent_ledger_warning_explains_exit_processing_is_suspended(open_positions):
    mode = {
        "market": "tw_day_trade_multi_basis_22", "label": "多基底22",
        "session_date": DAY, "open_position_count": open_positions,
        "engine_status": "critical_ledger_state_divergence",
    }
    issues = dashboard._operational_issues(
        modes=[mode], preopen={}, observed=datetime(2026, 9, 24, 11, tzinfo=TAIPEI),
    )
    issue = next(row for row in issues if row["code"] == "critical_ledger_state_divergence")
    assert issue["severity"] == "error"
    assert "行情處理" in issue["detail"]
    assert "停損及收盤沖銷不會自動處理" in issue["detail"]
    assert "不能直接解除隔離" in issue["detail"]


@pytest.mark.parametrize("source_time,warning", [("09:00:12", False), ("09:01:00", False), ("09:10:03", True)])
def test_counterfactual_later_signal_is_not_silently_presented_as_causal(source_time, warning):
    mode = {"market": "tw_day_trade_100m", "label": "100m", "session_date": DAY,
            "counterfactual_open_replay": True, "signal_at": f"{DAY}T09:01:00+08:00",
            "source_signal_at": f"{DAY}T{source_time}+08:00"}
    issues = dashboard._operational_issues(
        modes=[mode], preopen={}, observed=datetime(2026, 9, 24, 11, tzinfo=TAIPEI),
    )
    assert any(row["code"] == "replay_signal_after_simulated_time" for row in issues) is warning


@pytest.mark.parametrize("provisional", [False, True])
def test_provisional_replay_discloses_unknown_source_gaps(provisional):
    mode = {"market": "tw_day_trade_100m", "label": "100m", "session_date": DAY,
            "simulation_replay": True, "provisional_minute_source_coverage": provisional}
    issues = dashboard._operational_issues(
        modes=[mode], preopen={}, observed=datetime(2026, 9, 24, 14, tzinfo=TAIPEI))
    matches = [row for row in issues if row["code"] == "provisional_minute_source_coverage"]
    assert bool(matches) is provisional
    if provisional:
        assert matches[0]["severity"] == "warning"
        assert "結果可能改變" in matches[0]["detail"]
        assert "不是券商成交" in matches[0]["detail"]


def test_later_live_session_still_discloses_provisional_cumulative_history():
    mode = {"market": "tw_day_trade_unit_mgda_2m_20261103", "label": "200 萬",
            "session_date": DAY, "simulation_replay": False,
            "provisional_minute_source_coverage": False,
            "cumulative_provisional_minute_source_coverage": True,
            "provisional_history_from": "2026-01-02"}
    issues = dashboard._operational_issues(
        modes=[mode], preopen={}, observed=datetime(2026, 9, 24, 14, tzinfo=TAIPEI))
    match = next(row for row in issues if row["code"] == "cumulative_provisional_minute_source_coverage")
    assert match["severity"] == "warning"
    assert "累積權益" in match["detail"]
    assert "不是券商成交" in match["detail"]


def test_public_status_retains_cumulative_history_warning_after_session_projection(fragmented_accounts):
    from stockagent.live.public_dashboards import sanitize_tw_status

    root, now, active = fragmented_accounts
    path = root / "state.json"
    state = json.loads(path.read_text())
    state["modes"][active[0]].update(
        simulation_replay=False, provisional_minute_source_coverage=False,
        cumulative_provisional_minute_source_coverage=True,
        provisional_history_from="2026-01-02",
    )
    path.write_text(json.dumps(state))
    snapshot = dashboard.build_dashboard_snapshot(state_dir=root, now=now, session_date=DAY,
        include_ledger_session_dates=False)
    public = sanitize_tw_status(snapshot)
    selected = next(row for row in public["modes"] if row["market"] == active[0])
    assert selected["simulation_replay"] is False
    assert selected["cumulative_provisional_minute_source_coverage"] is True
    assert selected["provisional_history_from"] == "2026-01-02"
    assert any(issue["code"] == "cumulative_provisional_minute_source_coverage"
               and issue["market"] == active[0] for issue in public["operational_issues"])
