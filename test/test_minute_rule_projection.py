"""Small provider generations with real, sealed row parts and ordinary Polars files."""

from datetime import date, timedelta
import hashlib
import json
import os

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from stockagent.data import partitioned_parquet as parts
from stockagent.data.tw_minute import _load_minute_short_rules as load


DAY = date(2024, 1, 5)
DAYS = [0, 3, 4, 6]
SESSIONS = np.asarray([DAY + timedelta(days=i) for i in DAYS], dtype="datetime64[D]")
SYMBOLS = ("0001", "0002", "Ｘ")
FIELDS = (
    "_twpub_day_trade_eligible",
    "_twpub_day_trade_short_open",
    "_twpub_margin_short_evidence_next_session",
    "_twpub_short_capacity_shares_next_session",
)


@pytest.fixture(autouse=True)
def isolated_capacity_controls(tmp_path, monkeypatch):
    from stockagent.data_sync import cache_capacity

    controls = tmp_path / "controls"
    controls.mkdir()
    monkeypatch.setattr(cache_capacity, "CONTROL_ROOT", controls)
    monkeypatch.setattr(cache_capacity, "_admit_backing_volume", lambda *_: {})


def example(rows):
    return pa.table(
        {
            "date": pa.array(
                [
                    DAY + timedelta(days=r[0]) if r[0] is not None else None
                    for r in rows
                ],
                type=pa.date32(),
            ),
            "symbol": pa.array([r[1] for r in rows], type=pa.string()),
            **{
                name: pa.array([r[j + 2] for r in rows], type=pa.float64())
                for j, name in enumerate(FIELDS)
            },
            "unused": [True] * len(rows),
        }
    )


def bar(day, symbol=SYMBOLS[0], shares=100, eligible=1, direction=1, evidence=1):
    return day, symbol, eligible, direction, evidence, shares


def store(tmp_path, rows, n):
    path = tmp_path / "rules.parquet"
    table = example(rows)
    if n:
        parts.write_partitioned_table(
            table,
            path,
            source_identity={"source": "fixed"},
            period="rows",
            date_column=None,
            partition_rows=n,
        )
    else:
        pq.write_table(table, path)
    return path


def check(path, cells):
    opened, capacity, digest = load(path, symbols=SYMBOLS, dates=SESSIONS)
    expected = np.asarray(cells, dtype=np.int64)
    np.testing.assert_array_equal(opened, expected > 0)
    np.testing.assert_array_equal(capacity, expected)
    assert opened.dtype == np.bool_ and capacity.dtype == np.int64
    assert (
        digest
        == hashlib.sha256((expected > 0).tobytes() + expected.tobytes()).hexdigest()
    )


@pytest.mark.parametrize("n", [None, 1, 2, 3, 5, 7, 100])
def test_shift_uses_previous_session_and_every_part_even_when_unsorted(tmp_path, n):
    a, b, c = SYMBOLS
    other = bar(3, "OUTSIDE")
    rows = [
        bar(-1, a, 2000),
        bar(None),
        bar(0, b, 1100, eligible=0),
        bar(0, a, 200),
        bar(6, a),
        bar(4, a, 800),
        bar(3, a, 300, direction=0),
        bar(1, b, 9999),
        bar(1, b, 9999),
        bar(3, b),
        bar(6, b),
        other,
        other,
        bar(6, c),
        bar(4, c, 420),
        bar(40, c, 500),
        bar(3, None),
    ]
    check(
        store(tmp_path, rows, n), [[0, 0, 0], [0, 1100, 0], [300, 0, 0], [800, 0, 420]]
    )


@pytest.mark.parametrize("n", [None, 2, 5])
@pytest.mark.parametrize(
    "bad", [None, -1, 0, 0.125, np.nan, np.inf, -np.inf, float(2**63)]
)
def test_invalid_shares_never_wrap_or_borrow_a_more_distant_session(tmp_path, bad, n):
    rows = [bar(0, shares=900), bar(3, shares=bad), bar(4, shares=500), bar(6)]
    check(store(tmp_path, rows, n), [[0, 0, 0], [900, 0, 0], [0, 0, 0], [500, 0, 0]])


@pytest.mark.parametrize("n", [None, 1, 2, 5])
@pytest.mark.parametrize("case", ["duplicate", "no_rows", "no_evidence", "only_gaps"])
def test_absence_and_repeated_cells_rejected_across_members(tmp_path, n, case):
    rows, msg = {
        "duplicate": (
            [bar(0), bar(3), bar(4), bar(6), bar(0)],
            "duplicate date-symbol",
        ),
        "no_rows": ([bar(-1), bar(50), bar(None)], "no overlapping"),
        "no_evidence": ([bar(0, evidence=None), bar(3), bar(6)], "no point-in-time"),
        "only_gaps": ([bar(1), bar(2)], "no point-in-time"),
    }[case]
    with pytest.raises(RuntimeError, match=msg):
        load(store(tmp_path, rows, n), symbols=SYMBOLS, dates=SESSIONS)


@pytest.mark.parametrize(
    "bad", ["duplicate_name", "empty", "unsorted", "missing", "repeated_day"]
)
def test_rule_axes_must_admit_unambiguous_alignment(tmp_path, bad):
    names, days = {
        "duplicate_name": (SYMBOLS[:1] * 2, SESSIONS),
        "empty": ((), SESSIONS),
        "unsorted": (SYMBOLS, SESSIONS[::-1]),
        "missing": (SYMBOLS, np.asarray(["NaT"], dtype="datetime64[D]")),
        "repeated_day": (SYMBOLS, np.append(SESSIONS, SESSIONS[-1])),
    }[bad]
    with pytest.raises(ValueError, match="axes"):
        load(store(tmp_path, [bar(0), bar(3)], 1), symbols=names, dates=days)


def target(path, n=0):
    manifest = parts.manifest_path(path)
    return manifest.parent / json.loads(manifest.read_bytes())["members"][n]["path"]


def test_unqueried_member_corruption_blocks_before_return(tmp_path):
    path = store(tmp_path, [bar(-90), bar(0), bar(3)], 1)
    check(path, [[0, 0, 0], [100, 0, 0], [0, 0, 0], [0, 0, 0]])
    skipped = target(path)
    skipped.chmod(0o600)
    blob = skipped.read_bytes()
    skipped.write_bytes(blob[:10] + bytes([blob[10] ^ 1]) + blob[11:])
    skipped.chmod(0o444)
    with pytest.raises(ValueError):
        load(path, symbols=SYMBOLS, dates=SESSIONS)


@pytest.mark.parametrize("field", ["skipped", "active", "pointer"])
def test_two_sided_fence_includes_unqueried_members_and_head(
    tmp_path, monkeypatch, field
):
    path = store(tmp_path, [bar(-90), bar(0), bar(3), bar(99)], 1)
    victim = (
        parts.manifest_path(path)
        if field == "pointer"
        else target(path, int(field == "active"))
    )
    obj = pq.ParquetFile.iter_batches
    events = []

    def observe(self, *args, **kwargs):
        if "symbol" in kwargs.get("columns", []):
            events.append(True)
        yield from obj(self, *args, **kwargs)
        if len(events) == 2:
            clone = victim.with_suffix(".other")
            clone.write_bytes(victim.read_bytes())
            clone.chmod(victim.stat().st_mode & 0o777)
            os.replace(clone, victim)

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", observe)
    with pytest.raises(ValueError, match="changed"):
        load(path, symbols=SYMBOLS, dates=SESSIONS)
    assert len(events) == 2


def test_exact_date_decoding_selects_both_sides_of_split_session(tmp_path, monkeypatch):
    rows = [
        bar(-700),
        bar(-500),
        bar(0),
        bar(3),
        bar(3, SYMBOLS[1]),
        bar(0, SYMBOLS[1]),
        bar(9),
        bar(11),
        bar(None),
        bar(16),
    ]
    path = store(tmp_path, rows, 2)
    obj = pq.ParquetFile.iter_batches
    events = []

    def observe(self, *args, **kwargs):
        if "symbol" in kwargs.get("columns", []):
            assert tuple(kwargs["columns"]) == ("date", "symbol", *FIELDS)
            assert kwargs["batch_size"] <= 65536 and not kwargs["use_threads"]
            events.append(True)
        yield from obj(self, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", observe)
    check(path, [[0, 0, 0], [100, 100, 0], [0, 0, 0], [0, 0, 0]])
    assert len(events) == 2


@pytest.mark.parametrize("layout", ["year", "month", "timestamp"])
def test_non_row_or_non_date32_input_uses_bounded_batches(tmp_path, layout):
    path = tmp_path / "fallback.parquet"
    t = example([bar(0), bar(3), bar(4), bar(6)])
    kwargs = {"period": layout}
    if layout == "timestamp":
        t = t.set_column(0, "date", t.column("date").cast(pa.timestamp("us")))
        kwargs = {"period": "rows", "date_column": None, "partition_rows": 2}
    parts.write_partitioned_table(
        t, path, source_identity={"source": "fixed"}, **kwargs
    )
    check(path, [[0, 0, 0], [100, 0, 0], [100, 0, 0], [100, 0, 0]])


@pytest.mark.parametrize("phase", ["clock", "data"])
def test_projection_row_counts_are_bound_to_each_footer(tmp_path, monkeypatch, phase):
    path = store(tmp_path, [bar(0), bar(3), bar(4), bar(6)], 2)
    read, chunks = pq.ParquetFile.read, pq.ParquetFile.iter_batches

    def partial_clock(obj, *args, **kw):
        return read(obj, *args, **kw).slice(0, 1)

    def partial_batches(obj, *args, **kw):
        for batch in chunks(obj, *args, **kw):
            yield batch.slice(0, 1)

    if phase == "clock":
        monkeypatch.setattr(pq.ParquetFile, "read", partial_clock)
    else:
        monkeypatch.setattr(pq.ParquetFile, "iter_batches", partial_batches)
    with pytest.raises(ValueError, match="row count mismatch"):
        load(path, symbols=SYMBOLS, dates=SESSIONS)


@pytest.mark.parametrize("n", [None, 1, 2, 3])
def test_bad_value_in_date_gap_is_not_hidden_by_batch_boundaries(tmp_path, n):
    import polars as pl

    table = example([bar(0), bar(1), bar(3)])
    table = table.set_column(5, FIELDS[-1], pa.array(["100", "bad", "100"]))
    path = tmp_path / "gap.parquet"
    if n is None:
        pq.write_table(table, path)
    else:
        parts.write_partitioned_table(
            table,
            path,
            source_identity={"source": "fixed"},
            period="rows",
            date_column=None,
            partition_rows=n,
        )
    with pytest.raises(pl.exceptions.InvalidOperationError, match="conversion"):
        load(path, symbols=SYMBOLS, dates=SESSIONS)
