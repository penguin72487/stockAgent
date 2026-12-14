"""Synthetic ledger and inventory observations. No market data or network calls."""

from datetime import datetime, timezone
import json
import sqlite3

import pytest

from stockagent.data_sync.binance_repair_coverage import assess_repairs

REPAIR = "quarantined_repair_required"
INVALID = "quarantined_source_invalid"
TIME = datetime(2024, 4, 1, tzinfo=timezone.utc).isoformat()
SPOT = ("spot", "樣本幣_USDT", "2024-02")
UM = ("um", "USDT_240329", "2024-03")
CM = ("cm", "USD_230331", "2023-02")


def _plan(*units):
    return [dict(market=m, symbol=s, month=p) for m, s, p in units]


def _row(unit, day=0, *, status="complete", rows=1440, wrong=False):
    m, s, p = unit
    base = f"data/futures/{m}" if m != "spot" else "data/spot"
    grain = "daily" if day else "monthly"
    date = f"{p}-{day:02d}" if day else p
    key = f"{base}/{grain}/klines/{s}/1m/{s}-1m-{date}.zip"
    if status == "complete":
        path = "other" if wrong else f"partitions/{m}/{s}/{p}.parquet"
        return key, "private-tag", status, "d" * 64, rows, path, TIME, None
    return (
        key,
        "private-tag",
        status,
        None,
        None,
        None,
        TIME,
        "private error: invalid OHLCV rows",
    )


def _args(plan, entries=(), present=()):
    rows = {r[0]: r for r in entries}
    return dict(
        repairs=plan,
        noncomplete=[r for r in entries if r[2] != "complete"],
        lookup=rows.get,
        has_partition=lambda *unit: unit in present,
        tick=lambda: None,
    )


def test_calendar_states_ledger_and_inventory_are_separate():
    records = [
        _row(SPOT, status=REPAIR),
        _row(UM, status=REPAIR),
        _row(CM, rows=212),
        _row(UM, 1, rows=1400),
        _row(UM, 2, rows=1441),
        _row(UM, 3, wrong=True),
        _row(UM, 4, status=INVALID),
        _row(UM, 5, status="failed"),
        _row(("spot", "other", "2020-08"), 9, status=INVALID),
    ]
    args = _args(_plan(SPOT, CM), records, [SPOT, UM])
    q = assess_repairs(**args)
    assert [
        q[k]
        for k in ("planned", "durable", "both", "plan_only", "durable_only", "months")
    ] == [2, 2, 1, 1, 1, 3]
    assert q["monthly"] == {REPAIR: 2, "complete": 1}
    assert q["markets"]["cm"]["monthly_output_ok"] == 1
    assert q["repair_causes"] == {"ohlcv": 2}
    assert q["missing_partitions"] == q["markets"]["cm"]["missing_without_state"] == 1
    assert q["partition_by_day_state"] == {
        "present_none": 1,
        "present_partial": 1,
        "missing_none": 1,
    }
    assert q["month_spans"]["state"] == dict(none=2, partial=1, all=0)
    assert q["daily"] == dict(
        calendar=88,
        absent=83,
        complete=3,
        lt_1440=1,
        gt_1440=1,
        eq_1440=1,
        reported_rows=4281,
        expected_output=2,
        wrong_output=1,
        rows_1440_at_output=0,
        failed=1,
        quarantined_source_invalid=1,
    )
    assert q["daily_source_invalid"] == dict(
        total=2,
        within_repairs=1,
        outside_repairs=1,
        causes={"ohlcv": 2},
        markets={"spot": 1, "um": 1},
    )
    assert q["outside_rows"] == 1 and q["lookups"] == 92
    output = json.dumps(q, ensure_ascii=False)
    assert all(
        x not in output
        for x in (
            "private",
            "data/",
            "partitions/",
            TIME,
            SPOT[1],
            UM[1],
            CM[1],
            "invalid OHLCV rows",
        )
    )
    # Input iteration order is irrelevant. Names and all eight ledger fields remain bound.
    assert q == assess_repairs(
        **_args(_plan(CM, SPOT), list(reversed(records)), [UM, SPOT])
    )
    records[4] = _row(UM, 2, rows=1442)
    other = assess_repairs(**_args(_plan(SPOT, CM), records, [SPOT, UM]))
    assert q["audit_sha256"] != other["audit_sha256"]


@pytest.mark.parametrize("present", [False, True])
def test_all_daily_counts_are_not_a_coverage_certificate(present):
    rows = [_row(SPOT, status=REPAIR)] + [_row(SPOT, d) for d in range(1, 30)]
    db = sqlite3.connect(":memory:")
    try:
        db.execute(
            "CREATE TABLE archive_objects(object_key TEXT PRIMARY KEY,etag TEXT,status TEXT,"
            "sha256 TEXT,row_count INTEGER,output_path TEXT,downloaded_at_utc TEXT,error TEXT)"
        )
        db.executemany("INSERT INTO archive_objects VALUES(?,?,?,?,?,?,?,?)", rows)
        db.execute("PRAGMA query_only=ON")
        queried = []

        def get(key):
            queried.append(key)
            return db.execute(
                "SELECT * FROM archive_objects WHERE object_key=? COLLATE BINARY",
                (key,),
            ).fetchone()

        q = assess_repairs(
            repairs=_plan(SPOT),
            noncomplete=db.execute(
                "SELECT * FROM archive_objects WHERE status IS NOT 'complete'"
            ),
            lookup=get,
            has_partition=lambda *_: present,
            tick=lambda: None,
        )
    finally:
        db.close()
    assert len(queried) == len(set(queried)) == q["lookups"] == 30
    assert q["daily"]["reported_rows"] == 41760
    assert all(counts["all"] == 1 for counts in q["month_spans"].values())
    assert q["missing_partitions"] == int(not present)
    assert q["monthly"] == {REPAIR: 1}
    for name in (
        "authorization",
        "partition_contents_verified",
        "minute_coverage_verified",
        "source_current",
    ):
        assert q[name] is False


def test_no_daily_rows_and_failed_outside_plan():
    records = [_row(UM, status="failed")]
    r = assess_repairs(**_args(_plan(CM), records))
    assert r["daily"] == {"calendar": 28, "absent": 28}
    assert (
        r["monthly"] == {"absent": 1} and r["outside_rows"] == 1 and r["plan_only"] == 1
    )
    assert r["month_spans"]["state"]["none"] == 1
    assert r["noncomplete"] == {"failed": 1}


@pytest.mark.parametrize(
    "unit",
    [
        ("coin", "x", "2020-01"),
        ("um", "a_PERP", "2020-01"),
        ("cm", "b", "2020-01"),
        ("spot", "../x", "2020-01"),
        ("spot", "", "2020-01"),
        ("spot", "x", "2020-2"),
        ("spot", "x", "2020-13"),
        ("spot", "x", "0000-01"),
        ("spot", "\0", "2020-01"),
    ],
)
def test_invalid_plan_unit(unit):
    with pytest.raises(ValueError):
        assess_repairs(**_args(_plan(unit)))


def test_duplicates_missed_exception_wrong_status_and_replay_refused():
    row = _row(SPOT, status=REPAIR)
    args = _args(_plan(SPOT), [row])
    changed = list(row)
    changed[1] = "changed private tag"
    for modifications in (
        {"repairs": _plan(SPOT, SPOT)},
        {"repairs": _plan(SPOT) * 8193},
        {"noncomplete": [row, row]},
        {"noncomplete": [_row(SPOT)]},
        {"noncomplete": [_row(SPOT, 1, status=REPAIR)]},
        {"noncomplete": [_row(SPOT, status=INVALID)]},
        {"noncomplete": [_row(CM, 29, status=INVALID)]},
        {"noncomplete": []},
        {"lookup": lambda _: None},
        {"lookup": lambda _: tuple(changed)},
        {"lookup": lambda _: _row(CM)},
        {"has_partition": lambda *_: 1},
    ):
        with pytest.raises(ValueError) as error:
            assess_repairs(**(args | modifications))
        assert "private" not in str(error.value) and SPOT[1] not in str(error.value)


@pytest.mark.parametrize(
    ("column", "value"),
    [
        (1, None),
        (2, "unknown"),
        (3, "0" * 64),
        (4, True),
        (4, 0),
        (5, None),
        (6, "2024-04-01T00:00:00+08:00"),
        (7, "unexpected error"),
    ],
)
def test_malformed_completed_state(column, value):
    row = list(_row(SPOT, 1))
    row[column] = value
    with pytest.raises(ValueError):
        assess_repairs(**_args(_plan(SPOT), [tuple(row)]))


def test_progress_failure_stops_a_stream_before_emitting():
    args = _args(_plan(*[("spot", f"unit{i}", "2020-01") for i in range(20)]))
    seen = []

    def guard():
        if seen:
            raise TimeoutError("stopped")

    with pytest.raises(TimeoutError):
        assess_repairs(**(args | dict(lookup=seen.append, tick=guard)))
    assert 0 < len(seen) <= 128


def test_no_repair_in_plan_still_accounts_for_durable_ledger_rows():
    row = _row(SPOT, status=REPAIR)
    kwargs = _args([], [row, _row(SPOT, 1), _row(CM, 4, status=INVALID)])
    result = assess_repairs(**kwargs)
    assert result["planned"] == result["both"] == result["plan_only"] == 0
    assert result["durable"] == result["months"] == result["durable_only"] == 1
    assert result["daily"]["absent"] == 28
    assert result["daily"]["complete"] == 1
    assert (
        result["outside_rows"] == result["daily_source_invalid"]["outside_repairs"] == 1
    )
    assert result["lookups"] == 31
    assert result["partition_by_day_state"] == {"missing_partial": 1}
    assert not result["authorization"]


def test_final_progress_failure_cannot_return_a_partial_projection():
    calls = []
    args = _args(_plan(SPOT))

    def tick():
        if calls:
            raise TimeoutError("after the last day")

    with pytest.raises(TimeoutError, match="last day"):
        assess_repairs(**(args | dict(lookup=calls.append, tick=tick)))
    assert len(calls) == 30


def test_empty_plan_and_ledger_do_not_authorize_coverage():
    events = []
    result = assess_repairs(**(_args([]) | dict(tick=lambda: events.append(True))))
    assert events == [True, True]
    assert result["lookups"] == result["months"] == result["outside_rows"] == 0
    assert not result["authorization"]
    assert not result["source_current"]
    assert not result["minute_coverage_verified"]
    assert not result["partition_contents_verified"]
