"""The append cache never gives an unselected/changed journal a new authority."""
import json
import math
import sqlite3

import pytest

from paper_journal_fixtures import seed
from stockagent.live import paper_journal as journal
from stockagent.live import tw_day_trade_dashboard as dashboard
from stockagent.live.latest_signal_projection import LatestSignalProjection


DAY = "2026-11-23"
SCHEMA = {"market", "symbol", "session_date", "signal_id", "target_weight"}


def _row(market, signal_id, symbol, weight):
    return {"market": market, "symbol": symbol, "session_date": DAY,
            "signal_id": signal_id, "target_weight": weight}


def _encode(rows):
    return "".join(json.dumps(row) + "\n" for row in rows).encode()


def _project(path, targets, *, roster=None):
    info = path.stat()
    generation = info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
    return LatestSignalProjection(path, path.parent / "cache", day=DAY, targets=targets,
                                  fields=SCHEMA, schema="test", generation=generation, roster=roster)


def _explode_if_read(*args, **kwargs):
    raise AssertionError("unchanged source should not be decoded")


def test_cold_and_one_changed_mode_are_exact_without_rewriting_others(tmp_path):
    a, b, c = _row("A", "a1", "2330", -0.0), _row("B", "b1", "2317", 0.2), _row("A", "a1", "0050", 0.3)
    new = [_row("B", "b2", "00878", -0.4), _row("B", "b2", "2330", 0.2)]
    origin, _ = seed(tmp_path, _encode([a, b, c]))
    base = _project(origin, {"A": ("a1", 2), "B": ("b1", 1)})
    assert base.read(_explode_if_read) is None
    assert base.seed([a, b, c])
    cold = _project(origin, base.targets).read(_explode_if_read)
    assert cold == [a, b, c]
    assert math.copysign(1.0, cold[0]["target_weight"]) == -1.0
    with sqlite3.connect(base.database) as conn:
        conn.execute("CREATE TRIGGER retain_unchanged BEFORE INSERT ON mode_rows "
                     "WHEN NEW.market='A' BEGIN SELECT RAISE(ABORT,'unexpected rebuild'); END")

    # A second mode elsewhere in the shared journal must not get decoded or
    # acquire membership simply because it happened to append in the interval.
    suffix = _encode([_row("A", "obsolete_a", "2330", 0.1), *new])
    journal.append_paper_journal(origin, suffix, require_line_boundary=True)
    successor = _project(origin, {"A": ("a1", 2), "B": ("b2", 2)})
    seen = []

    def decode(data):
        seen.append(data)
        return dashboard._decode_latest_signal_append(data, day=DAY, targets=successor.targets)

    assert successor.read(decode) == [a, c, *new]
    assert seen == [suffix]  # Raw old bytes were not fed to the decoder.
    assert _project(origin, successor.targets).read(_explode_if_read) == [a, c, *new]


def test_first_signal_of_a_second_mode_grows_the_same_committed_projection(tmp_path):
    a, b = _row("A", "a1", "2330", -0.2), _row("B", "b1", "0050", 0.2)
    origin, _ = seed(tmp_path, _encode([a]))
    base = _project(origin, {"A": ("a1", 1)}, roster=("A", "B"))
    assert base.seed([a])
    journal.append_paper_journal(origin, _encode([b]), require_line_boundary=True)
    successor = _project(origin, {"A": ("a1", 1), "B": ("b1", 1)}, roster=("B", "A"))
    assert successor.database == base.database
    assert successor.read(lambda data: [json.loads(data)]) == [a, b]


@pytest.mark.parametrize("kind", ["rewrite", "duplicate", "incomplete", "same_identity_correction", "corrupt"])
def test_bad_delta_or_projection_does_not_supply_rows(tmp_path, kind):
    a, b = _row("A", "a1", "2330", -0.2), _row("B", "b1", "0050", 0.2)
    origin, parent = seed(tmp_path, _encode([a, b]))
    base = _project(origin, {"A": ("a1", 1), "B": ("b1", 1)})
    assert base.seed([a, b])
    new = _row("B", "b2", "00878", -0.4)
    targets = {"A": ("a1", 1), "B": ("b2", 1)}
    if kind == "rewrite":
        origin.write_bytes(_encode([a, b, new]))
        journal.publish_snapshot(origin, operation="replace", expected_parent=parent["head"]["sha256"])
    elif kind == "corrupt":
        with sqlite3.connect(base.database) as conn:
            conn.execute("UPDATE mode_rows SET payload=? WHERE market='A'", (b"corrupt",))
        targets = base.targets
    else:
        rows = {"duplicate": [new, new], "incomplete": [b],
                "same_identity_correction": [a | {"target_weight": 0.4}, new]}[kind]
        journal.append_paper_journal(origin, _encode(rows), require_line_boundary=True)
    attempt = _project(origin, targets)
    assert attempt.read(lambda data: dashboard._decode_latest_signal_append(
        data, day=DAY, targets=targets)) is None
