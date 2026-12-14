"""Replay independently held updates on private spot trees."""

import json
import polars as pl
import pytest
from stockagent.data.working_parquet import reference_path
from stockagent.data_sync import binance_month_history as hist
from stockagent.data_sync import binance_restored_months as reader
import test_binance_restore_scope as f
import test_binance_restore_gate as oracle

month = f.month
S = f.SCOPE
DAY = f.DAY
ZERO = "0" * 64


def source(root):
    path = root / f.relative(S["symbol"])
    root.mkdir(mode=0o700)
    path.parent.mkdir(parents=True)
    return path


def correction(frame, index):
    return frame.with_columns(
        archive_etag=pl.lit("edit-" + str(index)),
        available_at_utc=pl.lit(f"2024-04-01T00:{index:02}:00.000Z"),
        volume=pl.col("volume") + float(index + 1),
        taker_buy_base_volume=pl.lit(-0.0),
    )


def prepare(root, frame, kind="working", count=1, *, retry=False):
    path = source(root)
    days = list(frame.iter_slices(DAY))
    base = None
    initial = None
    legacy = None
    attempts = []
    if kind in ("working", "holes"):
        start = (
            days
            if kind == "working"
            else [d for i, d in enumerate(days) if i not in (5, 14)]
        )
        previous = f.working_trial.send(path, start)
        initial = reference_path(path).read_bytes()
        base = previous["source_sha256"]
        if kind == "holes":
            attempts.append([days[14], days[5]])
    elif kind == "empty":
        attempts.append(list(days))
    else:
        assert kind in ("flat", "relocated", "late")
        start = frame if kind != "late" else pl.concat(days[:14] + days[15:])
        f.artifact_io.atomic_write_parquet(path, start)
        base = legacy = f.digest(path.read_bytes())
        attempts.append([days[0]] if kind != "late" else [days[14]])
    for i in range(count):
        index = (i + 5) % 29
        item = correction(days[index], i)
        days[index] = item
        attempts.append([item, days[(index + 1) % 29]] if i == 0 else [item])
    if retry:
        attempts.append(attempts[-1])
    updates = []
    inputs = {}
    for i, frames in enumerate(attempts):
        if kind == "relocated" and i == 1:
            original = root.parent / "copy"
            path.rename(original)
            path.write_bytes(original.read_bytes())
            assert path.stat().st_ino != original.stat().st_ino
        name = f"batch-{i}"
        inputs[name] = tuple(x.clone() for x in frames)
        claim = f.working_trial.day_batch_sha256(frames, **S)
        item = f.working_trial.send(path, frames, base, pin=claim)
        after = reference_path(path).read_bytes()
        updates.append(hist.Update(name, base, claim, after))
        base = item["source_sha256"]
    truth = oracle.expected_values(pl.concat(days))
    target = reader.Month(
        **S,
        reference=f.digest(after),
        manifest=base,
        legacy=legacy,
        ordered_values=truth,
    )
    return dict(
        root=root,
        target=target,
        initial=initial,
        updates=tuple(updates),
        read_days=inputs.__getitem__,
        scope=f.digest(b"offline scope"),
    )


def run(case, **kw):
    expected = hist.history_digest(
        case["target"], case["initial"], case["updates"], scope=case["scope"]
    )
    options = dict(guard=lambda: None, expected_history=expected)
    options.update(kw)
    return hist.verify_history(**case, **options)


@pytest.mark.parametrize(
    "kind,count,origin,opened,total,decode,old",
    [
        ("working", 1, "working", 2, 58, 30, 0),
        ("holes", 0, "working", 2, 56, 29, 0),
        ("flat", 0, "flat", 1, 29, 29, 29),
        ("relocated", 1, "flat", 2, 58, 30, 29),
        ("late", 0, "flat", 1, 29, 29, 28),
        ("empty", 1, "empty", 2, 58, 30, 0),
    ],
)
def test_replay(tmp_path, month, kind, count, origin, opened, total, decode, old):
    case = prepare(tmp_path / "sample", month, kind, count, retry=True)
    keep = f.native.image(case["root"])
    left = run(case, share=False)
    right = run(case)
    assert left["members_decoded"] == left["members_verified"] == total
    assert (
        right["members_decoded"] == decode and right["decodes_reused"] == total - decode
    )
    assert left == dict(right, members_decoded=total, decodes_reused=0)
    assert (
        right["origin"] == origin
        and right["generations"] == opened
        and right["flat_days"] == old
    )
    assert not right["retry_execution_proved"] and not right["upstream_authenticated"]
    assert (
        not right["whole_tree_verified_here"]
        and not right["retirement_approved"]
        and not right["deployment_approved"]
    )
    first, last = right["updates"][0], right["updates"][-1]
    assert (
        not last["created"]
        and last["changed"] == []
        and last["after"] == last["before"]
    )
    if kind in ("flat", "relocated"):
        assert first["created"] and first["changed"] == []
    if kind == "holes":
        assert first["changed"] == [6, 15]
    if kind == "working":
        assert first["changed"] == [6] and first["incoming"] == 2
    assert keep == f.native.image(case["root"])
    print(
        "REPLAY",
        json.dumps(
            dict(
                kind=kind,
                origin=origin,
                opened=opened,
                total=total,
                decoded=decode,
                old=old,
                ordered=case["target"].ordered_values,
            ),
            sort_keys=True,
        ),
    )
