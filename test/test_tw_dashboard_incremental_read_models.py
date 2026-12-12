from __future__ import annotations

import json
from pathlib import Path

import pytest

from stockagent.live import tw_day_trade_dashboard as dashboard


DAY = "2026-11-12"


def row(market, signal, symbol, weight=0.2):
    return {"session_date": DAY, "market": market, "signal_id": signal,
            "symbol": symbol, "target_weight": weight, "status": "hold"}


def test_closed_default_rows_reuse_only_the_exact_sealed_head_shard_and_row_order(tmp_path, monkeypatch):
    import polars as pl

    path = tmp_path / "closed.parquet"
    frame = pl.DataFrame([row("mode", "signal", str(i), None if i == 11 else i / 10)
                          for i in range(12)]).with_columns(pl.lit(None, dtype=pl.String).alias("signal_source_path"))
    frame.write_parquet(path, row_group_size=3)
    schema = frame.with_row_index("__projection_row").schema
    paths = {DAY: (path, dashboard._projected_file_signature(path))}
    keys = [{"session_date": DAY, "__projection_row": i} for i in [11, 1, 2]]
    oracle = dashboard._rehydrate_narrow_signal_page(keys, paths, schema)
    selected = dashboard._rehydrate_narrow_signal_page(keys, paths, schema, sealed_default_head="a")
    assert selected == oracle
    shard = paths[DAY]
    assert dashboard._closed_default_signal_values(*shard, "b", keys) is None
    assert dashboard._closed_default_signal_values(*shard, "a", list(reversed(keys))) is None
    with monkeypatch.context() as patch:
        patch.setattr(dashboard, "_physical_signal_page_rows",
                      lambda *_: pytest.fail("must not decode exact closed values again"))
        assert selected == dashboard._rehydrate_narrow_signal_page(keys, paths, schema, sealed_default_head="a")
    cache = path.parent / "latest-closed-default-signal-values-v1"
    cache.write_bytes(cache.read_bytes()[:-2] + b"}}")
    assert dashboard._closed_default_signal_values(*shard, "a", keys) is None
    assert selected == dashboard._rehydrate_narrow_signal_page(keys, paths, schema, sealed_default_head="a")
    assert [item["symbol"] for item in selected] == ["11", "1", "2"]
    assert selected[0]["target_weight"] is None and "signal_source_path" not in selected[0]


def test_physical_page_preserves_row_offsets_nulls_and_cross_session_order(tmp_path, monkeypatch):
    import polars as pl
    import pyarrow.parquet as pq

    days = [DAY, "2026-11-13"]
    paths, frames = {}, {}
    for day in days:
        path = tmp_path / (day + ".parquet")
        frame = pl.DataFrame([{"session_date":day,"symbol":f"symbol-{i}","target_weight":None if i%3==0 else -i/100}
                              for i in range(80)])
        frame.write_parquet(path, row_group_size=5)
        assert pq.read_metadata(path).num_row_groups > 4
        paths[day] = path, dashboard._projected_file_signature(path)
        frames[day] = frame
    picked = [(days[0],79),(days[1],3),(days[0],1),(days[1],72)]
    schema = frame.with_row_index("__projection_row").schema
    keys = [{"session_date": day,"__projection_row":i} for day,i in picked]
    ranges = []
    scan = pl.scan_parquet

    class PhysicalScan:
        def __init__(self, path):
            self.path = path

        def slice(self, first, length):
            ranges.append((self.path, first, length))
            return scan(self.path).slice(first, length)

    # If a future change assigns the row index before trimming the physical
    # scan this real reader fails here; output equality alone cannot catch it.
    monkeypatch.setattr(pl, "scan_parquet", PhysicalScan)
    assert dashboard._rehydrate_narrow_signal_page(keys,paths,schema) == [
        frames[day].row(i,named=True) for day,i in picked]
    assert ranges == [(paths[days[0]][0],1,79),(paths[days[1]][0],3,70)]
    assert dashboard._rehydrate_narrow_signal_page([*keys,keys[0]],paths,schema) is None
    for invalid in (-1, 80, 2**65):
        assert dashboard._rehydrate_narrow_signal_page(
            [{"session_date":DAY,"__projection_row":invalid}],paths,schema) is None


def test_feature_probe_checks_a_shared_missing_path_once_but_not_other_candidates(tmp_path, monkeypatch):
    absent, present = (tmp_path / name / "summary.json" for name in ("absent", "present"))
    present.parent.mkdir()
    present.touch()
    source_rows = [row("m", "s", str(i)) | {"signal_source_path": str(path)}
                   for i, path in enumerate((absent, absent, present))]
    calls = []
    original = Path.is_file

    def observed(path):
        calls.append(path)
        return original(path)

    monkeypatch.setattr(Path, "is_file", observed)
    record = {"drivers": [{"feature": "x"}]}
    monkeypatch.setattr(dashboard, "_read_signal_feature_record", lambda _path: record)
    result = dashboard._lookup_signal_feature_drivers(tmp_path, {}, source_rows)
    assert calls.count(absent) == 1 and calls.count(present) == 1
    assert result == {"s": record, dashboard._signal_row_key(source_rows[2]): record}


@pytest.fixture
def projection(tmp_path, monkeypatch):
    root, cache = tmp_path / "state", tmp_path / "cache"
    root.mkdir()
    cache.mkdir()
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    source = root / "signals.jsonl"
    rows = []

    def build(extra=(), *, rewrite=None):
        if rewrite is not None:
            rows[:] = rewrite
            source.write_text("".join(json.dumps(value) + "\n" for value in rows))
        else:
            rows.extend(extra)
            with source.open("a") as handle:
                handle.writelines(json.dumps(value) + "\n" for value in extra)
        index = dashboard._ledger_session_index(source, recorded_at_fallback=False)
        assert index is not None
        assert dashboard._projected_ledger_session_frame(source, index=index, session_date=DAY,
            projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES) is not None
        verified = dashboard._validated_projected_ledger_session_file(source, index=index,
            session_date=DAY, projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES)
        assert verified is not None
        frame = dashboard._latest_signal_session_frame(source, day=DAY, full_path=verified.path,
            full_signature=verified.signature, full_sha256=verified.sha256, full_rows=verified.rows)
        assert frame is not None
        latest = {}
        for value in rows:
            latest[(value["session_date"], value["market"])] = value["signal_id"]
        unique = {}
        for i, value in enumerate(rows):
            if value["signal_id"] is not None and value["signal_id"] == latest[(value["session_date"], value["market"])]:
                unique[(value["session_date"], value["market"], value["symbol"])] = (i, value)
        expected = [{key: i if key == "__projection_row" else value.get(key) for key in frame.columns}
                    for i, value in sorted(unique.values())]
        assert frame.to_dicts() == expected  # Includes exact original row indices/order/NULL.
        receipt = verified.path.parent / "latest-decisions-v2" / f"{DAY}.json"
        return json.loads(receipt.read_text()), receipt

    return build


def test_latest_decisions_append_drops_old_targets_only_for_updated_mode(projection):
    first, _ = projection([row("a", "a0", "X"), row("a", "a0", "Y"),
                           row("b", "b0", "Z"), row("b", "b0", "W")])
    assert first["build_kind"] == "full_scan"
    second, _ = projection([row("a", "a1", "Y", None)])
    assert second["build_kind"] == "verified_append_delta"
    assert second["delta_rows_read"] == 1
    third, _ = projection([row("a", "a1", "X", 0.0), row("a", "a1", "Y", -0.4)])
    assert third["build_kind"] == "verified_append_delta"
    assert third["delta_rows_read"] == 2


def test_latest_decisions_revived_old_id_requires_full_oracle(projection):
    projection([row("a", "a0", "X"), row("a", "a0", "Y")])
    projection([row("a", "a1", "Z")])
    receipt, _ = projection([row("a", "a0", "X", 0.9)])
    assert receipt["build_kind"] == "full_scan"
    assert receipt["rows"] == 2  # Original a0/Y must reappear, not get lost.


@pytest.mark.parametrize("damage", ["lineage", "spans", "seen", "hash"])
def test_latest_decisions_damaged_parent_never_authorizes_delta(projection, damage):
    receipt, path = projection([row("a", "a0", "X")])
    if damage == "lineage":
        receipt["source_provenance"]["source_lineage"] = "foreign"
    elif damage == "spans":
        receipt["source_provenance"]["spans"][0][0] += 1
    elif damage == "seen":
        receipt["seen_decision_keys"] = [None]
    else:
        receipt["parquet_sha256"] = "0" * 64
    path.write_text(json.dumps(receipt))
    changed, _ = projection([row("a", "a1", "Y")])
    assert changed["build_kind"] == "full_scan"


def test_latest_decisions_same_size_rewrite_retains_no_parent_authority(projection):
    projection([row("a", "a0", "X", 0.2)])
    receipt, _ = projection(rewrite=[row("a", "a0", "X", 0.8)])
    assert receipt["build_kind"] == "full_scan"
    receipt, _ = projection(rewrite=[row("a", "a0", "X", 0.7), row("a", "a1", "Y")])
    assert receipt["build_kind"] == "full_scan"


def test_latest_decisions_null_ids_remain_the_full_reader_semantics(projection):
    projection([row("a", None, "X"), row("b", "b0", "Y")])
    receipt, _ = projection([row("b", "b1", "Z")])
    assert receipt["build_kind"] == "full_scan"


def test_date_membership_rechecks_changed_child_without_relisting_healthy_days(tmp_path, monkeypatch):
    first, second = tmp_path / "2026-11-10", tmp_path / "2026-11-11"
    first.mkdir()
    second.mkdir()
    (first / "a.json").write_text("{}")
    dashboard._session_directory_has_json.cache_clear()
    glob = Path.glob
    scans = []

    def counted(path, pattern):
        if pattern == "*.json":
            scans.append(path.name)
        return glob(path, pattern)

    monkeypatch.setattr(Path, "glob", counted)
    assert dashboard._archived_session_dates(tmp_path) == (first.name,)
    assert sorted(scans) == [first.name, second.name]
    scans.clear()
    assert dashboard._archived_session_dates(tmp_path) == (first.name,)
    assert scans == []
    (second / "b.json").write_text("{}")
    assert dashboard._archived_session_dates(tmp_path) == (first.name, second.name)
    assert scans == [second.name]
    scans.clear()
    (first / "a.json").unlink()
    assert dashboard._archived_session_dates(tmp_path) == (second.name,)
    assert scans == [first.name]


@pytest.mark.parametrize("older", [b'{"signal_id":"a0",broken}\n', b'{"signal_id":"other",broken}\n'])
def test_batch_latest_reader_retains_stop_before_irrelevant_older_corruption(tmp_path, older):
    rows = [row("a", "a0", "X"), row("a", "a0", "Y")]
    (tmp_path / "signals.jsonl").write_bytes(older + b"".join(json.dumps(r).encode() + b"\n" for r in rows))
    state = {"enabled_markets": ["a"], "modes": {"a": {
        "session_date": DAY, "signal_id": "a0", "target_symbol_count": 2}}}
    values = [dashboard._latest_committed_signal_rows(tmp_path, state, day=DAY,
        mode="all", maximum_scan_rows=100, _batch_decode=variant) for variant in [False, True]]
    assert values == [rows, rows]


def test_batch_latest_reader_never_turns_selected_corruption_into_missing(tmp_path):
    (tmp_path / "signals.jsonl").write_bytes(json.dumps(row("a", "a0", "X")).encode()
        + b'\n{"signal_id":"a0",broken}\n')
    state = {"enabled_markets": ["a"], "modes": {"a": {
        "session_date": DAY, "signal_id": "a0", "target_symbol_count": 2}}}
    for variant in [False, True]:
        with pytest.raises(ValueError):
            dashboard._latest_committed_signal_rows(tmp_path, state, day=DAY,
                mode="all", maximum_scan_rows=100, _batch_decode=variant)


@pytest.mark.parametrize("bad", [b'{"signal_id":"other",broken', b'{"unrecognized":broken}'])
def test_batch_latest_reader_preserves_unknown_malformed_header_errors(tmp_path, bad):
    values = [row("a", "a0", "X"), row("a", "a0", "Y")]
    (tmp_path / "signals.jsonl").write_bytes(b"".join(json.dumps(r).encode() + b"\n" for r in values)
        + bad + b"\n")
    state = {"enabled_markets": ["a"], "modes": {"a": {
        "session_date": DAY, "signal_id": "a0", "target_symbol_count": 2}}}
    for variant in [False, True]:
        with pytest.raises(ValueError):
            dashboard._latest_committed_signal_rows(tmp_path, state, day=DAY,
                mode="all", maximum_scan_rows=100, _batch_decode=variant)


def test_complete_latest_read_profile_is_fixed_source_and_exact(tmp_path):
    from scripts.benchmark_dashboard_latency import profile_latest_decision_reads
    rows = [row("a", "a0", "X"), row("a", "a0", "Y")]
    source = tmp_path / "signals.jsonl"
    body = b"".join(json.dumps(r).encode() + b"\n" for r in rows)
    source.write_bytes(body)
    state = {"enabled_markets": ["a"], "modes": {"a": {
        "session_date": DAY, "signal_id": "a0", "target_symbol_count": 2}}}
    (tmp_path / "state.json").write_text(json.dumps(state))
    day = tmp_path / "position_history" / DAY
    day.mkdir(parents=True)
    (day / "a.json").write_text("{}")
    result = profile_latest_decision_reads(tmp_path, 1)
    assert result["captured_rows"] == 2
    assert result["decoder"]["per_line"]["n"] == 2
    assert result["decoder"]["batch"]["n"] == 2
    assert result["date_membership"][0]["dates"] == 1
    assert source.read_bytes() == body


@pytest.mark.parametrize("native", [True, False])
@pytest.mark.parametrize("batch", [True, False])
def test_latest_page_projection_keeps_every_original_page_field_and_null(tmp_path, monkeypatch, native, batch):
    if not native:
        monkeypatch.setattr(dashboard, "_latest_signal_narrow_decoder", lambda: None)
    values = [row("a", "a0", "X"), row("a", "a0", "Y", None)]
    for value in values:
        value.update(score=0.4, quote_at="2026-11-12T09:00:00+08:00", ask=100.1,
            reason=None, raw_score=0.0, filled_shares=0, filled_weight=0.0,
            requested_shares=1000, sizing_open_price=100.0,
            source_signal_at=None, upper_limit=110., lower_limit=90.,
            huge_unused_model_data={"features": list(range(100))})
    (tmp_path / "signals.jsonl").write_text("".join(json.dumps(value) + "\n" for value in values))
    state = {"enabled_markets": ["a"], "modes": {"a": {
        "session_date": DAY, "signal_id": "a0", "target_symbol_count": 2}}}
    expected = [{key: value for key, value in row.items() if key in dashboard._SIGNAL_PAGE_COLUMN_TYPES}
                for row in values]
    result = dashboard._latest_committed_signal_rows(tmp_path, state, day=DAY, mode="all",
        maximum_scan_rows=100, _narrow_projection=True, _batch_decode=batch)
    assert result == expected
    assert "huge_unused_model_data" not in result[0]


@pytest.mark.parametrize("batch", [True, False])
def test_typed_projection_does_not_skip_corruption_in_unknown_fields(tmp_path, batch):
    (tmp_path / "signals.jsonl").write_bytes(
        b'{"session_date":"2026-11-12","market":"a","signal_id":"a0","symbol":"X","unused":{broken}}\n')
    state = {"enabled_markets": ["a"], "modes": {"a": {
        "session_date": DAY, "signal_id": "a0", "target_symbol_count": 1}}}
    with pytest.raises(ValueError):
        dashboard._latest_committed_signal_rows(tmp_path, state, day=DAY, mode="all",
            maximum_scan_rows=100, _narrow_projection=True, _batch_decode=batch)


def test_verified_sealed_session_proves_only_a_bounded_decision_miss(tmp_path, monkeypatch):
    from stockagent.live import paper_journal as journal

    raw, sealed, cache = (tmp_path / name for name in ("raw", "sealed", "cache"))
    for path in (raw, sealed, cache):
        path.mkdir()
    source = raw / "signals.jsonl"
    values = [row("a", "opening", "X"), row("a", "later", "Y"), row("b", "later", "Z")]
    body = "".join(json.dumps(value) + "\n" for value in values).encode()
    source.write_bytes(body)
    projected = sealed / source.name
    journal.stage_sparse_signal_journal(source, projected, sealed_prefix_bytes=len(body),
        expected_generation=journal._generation(source.stat()))
    monkeypatch.setenv("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", str(cache))
    index = dashboard._ledger_session_index(projected, recorded_at_fallback=False)
    assert dashboard._materialize_projected_ledger_session_bounded(projected, index=index, session_date=DAY,
        projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES)
    assert dashboard._sealed_signal_tail_cannot_cover(projected, day=DAY, targets={"a": ("opening", 1)}, maximum_scan_rows=2)
    assert not dashboard._sealed_signal_tail_cannot_cover(projected, day=DAY, targets={"a": ("opening", 1)}, maximum_scan_rows=3)
    state = {"modes": {"a": {"session_date": DAY, "signal_id": "opening", "target_symbol_count": 1}}}

    with monkeypatch.context() as proof:
        proof.setattr(dashboard, "open_paper_journal_range", lambda *a, **k: pytest.fail("sealed miss should not scan raw bytes"))
        assert dashboard._latest_committed_signal_rows(sealed, state, day=DAY, mode="all", maximum_scan_rows=2,
                                                      _narrow_projection=True) is None

    positive = dashboard._latest_committed_signal_rows(sealed, state, day=DAY, mode="all", maximum_scan_rows=3,
                                                     _narrow_projection=True)
    assert positive == [values[0]]  # Negative proof never authorizes a substitute revision.
    extension = json.dumps(row("a", "opening", "W")).encode() + b"\n"
    journal.append_paper_journal(projected, extension, require_line_boundary=True)
    assert not dashboard._sealed_signal_tail_cannot_cover(projected, day=DAY, targets={"a": ("unseen", 1)}, maximum_scan_rows=2)
