"""Real working publication, not a snapshot or downloader state update."""

from hashlib import sha256
import json
from pathlib import Path

import polars as pl
import pytest

from downloader import artifact_io
from downloader.download_binance_public_archive import _canonical_merge
from downloader.source_parquet_io import read_parquet
from stockagent.data import parquet_io
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data.working_parquet import reference_path
from stockagent.data_sync.binance_closed_month import compare_month
from stockagent.data_sync.binance_working_month import (
    day_batch_sha256,
    publish_spot_days,
)
import test_binance_closed_month as samples

DAY, SCOPE, month, newer = samples.DAY, samples.SCOPE, samples.month, samples.newer


@pytest.fixture
def target(tmp_path):
    p = tmp_path / "spot" / SCOPE["symbol"] / (SCOPE["month"] + ".parquet")
    p.parent.mkdir(parents=True)
    return p


def parts(frame):
    return list(frame.iter_slices(DAY))


def send(path, days, base=None, *, guard=lambda: None, scope=SCOPE, pin=None):
    if pin is None:
        pin = day_batch_sha256(days, **scope)
    return publish_spot_days(
        path,
        days,
        expected_base_sha256=base,
        expected_days_sha256=pin,
        before_commit=guard,
        **scope,
    )


def physical(path):
    return {
        p.name: (
            p.stat().st_ino,
            p.stat().st_mtime_ns,
            sha256(p.read_bytes()).hexdigest(),
        )
        for p in path.parent.rglob("p_*.parquet")
    }


def assert_read(path, want):
    for data in (read_parquet(path), pl.from_arrow(parquet_io.read_table(path))):
        assert data.equals(want)
        assert data.schema == want.schema
        assert (
            data["taker_buy_base_volume"].to_numpy().tobytes()
            == want["taker_buy_base_volume"].to_numpy().tobytes()
        )


def test_late_corrections_retry_history(target, month, record_property):
    days = parts(month)
    initial = days[:5] + days[6:14] + days[15:]
    original = pl.concat(initial)
    first = send(target, initial[::-1])
    assert (first["written_partitions"], first["missing_days"]) == (27, 2)
    old = physical(target)
    late = send(target, [days[14], days[5]], first["source_sha256"])
    assert late["prefix_days"] == 5
    assert len(physical(target)) == 29 and old.items() <= physical(target).items()
    assert late["written_partitions"] == 2 and late["reused_partitions"] == 27
    assert_read(target, month)
    update = [
        newer(days[-1]),
        newer(days[0]).with_columns(taker_buy_base_volume=pl.lit(-0.0)),
    ]
    expected = _canonical_merge(month, update)
    second = send(target, update, late["source_sha256"])
    assert second["written_partitions"] == 2 and second["reused_partitions"] == 27
    latest = newer(days[-1]).with_columns(
        archive_etag=pl.lit("later"), available_at_utc=pl.lit("2024-03-04T00:00:00Z")
    )
    third = send(target, [latest], second["source_sha256"])
    assert third["prefix_days"] == 28 and third["written_partitions"] == 1
    current = _canonical_merge(expected, [latest])
    compare_month(current, read_parquet(target), **SCOPE)
    assert_read(target, current)
    assert_read(Path(first["source_path"]), original)
    assert_read(Path(second["source_path"]), expected)
    before = physical(target)
    ref = reference_path(target)
    head = ref.stat().st_ino, ref.read_bytes()
    repeated = send(target, [latest], third["source_sha256"])
    assert repeated["written_payload_bytes"] == 0 and not repeated["manifest_changed"]
    assert before == physical(target) and head == (ref.stat().st_ino, ref.read_bytes())
    assert len(before) == 32
    record_property(
        "leap_29",
        [
            [
                r[k]
                for k in (
                    "days",
                    "changed_days",
                    "written_partitions",
                    "reused_partitions",
                    "prefix_days",
                    "written_payload_bytes",
                )
            ]
            for r in (first, late, second, third, repeated)
        ],
    )


def test_preserve_legacy_and_another_month(target, month):
    days = parts(month)
    legacy = pl.concat([days[0], days[2]])
    artifact_io.atomic_write_parquet(target, legacy)
    frozen = target.read_bytes()
    pin = sha256(frozen).hexdigest()
    with pytest.raises(ValueError):
        send(target, [days[1]])
    version = send(target, [days[1]], pin)
    assert version["written_partitions"] == 3 and target.read_bytes() == frozen
    assert_read(target, month.head(3 * DAY))
    old = reference_path(target).read_bytes()
    march = target.with_name("2024-03.parquet")
    next_day = days[0].with_columns(
        open_time=pl.col("open_time") + 29 * 86_400_000,
        close_time=pl.col("close_time") + 29 * 86_400_000,
        archive_key=pl.col("archive_key").str.replace("2024-02", "2024-03"),
    )
    scope = dict(SCOPE, month="2024-03")
    created = send(march, [next_day], scope=scope)
    assert created["missing_days"] == 30
    changed = send(march, [newer(next_day)], created["source_sha256"], scope=scope)
    assert changed["written_partitions"] == 1
    assert_read(march, newer(next_day))
    assert old == reference_path(target).read_bytes() and target.read_bytes() == frozen


@pytest.mark.parametrize("failure", ["part", "inner", "reference", "committed"])
def test_interruption_at_real_boundaries(target, month, monkeypatch, failure):
    from stockagent.data import ordered_parquet_stream as stream

    days = parts(month)
    first = send(target, days[:3])
    previous = first["source_sha256"]
    frozen = reference_path(target).read_bytes()
    raw_write = artifact_io.atomic_write_json
    raw_archive = stream.atomic_write_json

    def write_ref(dst, *args, **kwargs):
        if dst == reference_path(target):
            if failure == "committed":
                raw_write(dst, *args, **kwargs)
            raise OSError("injected reference failure")
        return raw_write(dst, *args, **kwargs)

    def archive(*args, **kwargs):
        if failure == "inner":
            raw_archive(*args, **kwargs)
        raise OSError("injected before head")

    corrected = newer(days[2])
    with monkeypatch.context() as m:
        if failure in {"part", "inner"}:
            m.setattr(stream, "atomic_write_json", archive)
        else:
            m.setattr(artifact_io, "atomic_write_json", write_ref)
        with pytest.raises(OSError, match="injected"):
            send(target, [corrected], previous)
    if failure == "inner":
        # An incomplete seal is not eligible for takeover.
        assert reference_path(target).read_bytes() == frozen
        with pytest.raises(ValueError):
            send(target, [corrected], previous)
        assert_read(target, month.head(3 * DAY))
        return
    sealed = physical(target)
    assert len(sealed) == 4
    if failure == "committed":
        with pytest.raises(ValueError):
            send(target, [corrected], previous)
        previous = json.loads(reference_path(target).read_bytes())["source_sha256"]
    else:
        assert reference_path(target).read_bytes() == frozen
        assert_read(target, month.head(3 * DAY))
    done = send(target, [corrected], previous)
    assert done["written_partitions"] == 0 and sealed == physical(target)
    assert_read(target, _canonical_merge(month.head(3 * DAY), [corrected]))
    assert_read(Path(first["source_path"]), month.head(3 * DAY))


def test_refuse_altered_sources_and_stale_transitions(target, month):
    days = parts(month)
    base = send(target, days[:4])
    previous = base["source_sha256"]
    ref = reference_path(target)
    snapshot = ref.read_bytes()
    old = physical(target)
    day = days[1]
    signed = day.with_columns(taker_buy_base_volume=pl.lit(-0.0))
    assert day_batch_sha256([day], **SCOPE) != day_batch_sha256([signed], **SCOPE)
    for bad in (
        [signed],
        [day, day],
        [day.slice(1)],
        [day.reverse()],
        [day.drop("trade_count")],
        [
            day.with_columns(
                available_at_utc=pl.lit("2024-03-01T00:00:00Z"),
                archive_etag=pl.lit("before"),
            )
        ],
        [day.with_columns(volume=pl.lit(float("nan")))],
        [day.with_columns(symbol=pl.lit("BTCUSDT"))],
        [day.with_columns(source_priority=pl.lit(1, pl.Int8))],
        [day.with_columns(archive_etag=pl.lit("same clock"))],
        [day.with_columns(available_at_utc=pl.lit("2024-03-05T00:00:00Z"))],
        [],
    ):
        with pytest.raises(ValueError):
            send(target, bad, previous)
    with pytest.raises(ValueError):
        send(target, [newer(day)], previous, pin="0" * 64)
    with pytest.raises(ValueError):
        send(target, [newer(day)], "0" * 64)
    with pytest.raises(ValueError):
        send(target.with_name("2024-01.parquet"), [day])
    assert snapshot == ref.read_bytes() and physical(target) == old


def test_untouched_part_is_still_verified(target, month):
    days = parts(month)
    info = send(target, days[:3])
    with ParquetSource(target) as source:
        victim = source.members[0]
    before = reference_path(target).read_bytes()
    victim.chmod(0o600)
    victim.write_bytes(b"broken")
    victim.chmod(0o444)
    with pytest.raises(ValueError):
        send(target, [newer(days[2])], info["source_sha256"])
    assert before == reference_path(target).read_bytes()


def test_owner_check_refuses_lost_lease(target, month):
    days = parts(month)
    head = send(target, [days[0]])
    old = reference_path(target).read_bytes()
    calls = []

    def guard():
        calls.append(True)
        if len(calls) >= 3:
            raise OSError("lost upstream approval")

    with pytest.raises(OSError, match="lost upstream"):
        send(target, [days[1]], head["source_sha256"], guard=guard)
    assert reference_path(target).read_bytes() == old
    retry = send(target, [days[1]], head["source_sha256"])
    assert retry["written_partitions"] == 0
    assert_read(target, month.head(2 * DAY))


def footprint(target):
    """Snapshot sizes only, not physical device writes."""
    return {
        p.relative_to(target.parent): (
            p.stat().st_ino,
            p.stat().st_size,
            p.stat().st_blocks * 512,
        )
        for p in target.parent.rglob("*")
        if p.is_file()
    }


def test_incremental_charges_and_canonical_output(target, month, record_property):
    days = parts(month)
    cases = [
        days[:8] + days[9:22] + days[23:],
        [days[22], days[8]],
        [newer(days[7]), newer(days[22])],
        [newer(days[-1])],
        [newer(days[-1])],
    ]
    whole = target.parents[2] / "comparison"
    whole.mkdir()
    before = {}
    prior = None
    expected = None
    measures = []
    for i, batch in enumerate(cases):
        expected = _canonical_merge(expected, batch)
        physical_month = whole / f"{i}.parquet"
        artifact_io.atomic_write_parquet(physical_month, expected)
        saved = send(target, batch, prior)
        prior = saved["source_sha256"]
        assert_read(target, expected)
        after = footprint(target)
        assert before.keys() <= after.keys()
        added = {key: value for key, value in after.items() if before.get(key) != value}
        parts_new = {k: v for k, v in added.items() if k.name.startswith("p_")}
        assert sum(x[1] for x in parts_new.values()) == saved["written_payload_bytes"]
        assert len(parts_new) == saved["written_partitions"]
        controls = sum(x[1] for k, x in added.items() if k not in parts_new)
        measures.append(
            dict(
                whole_bytes=physical_month.stat().st_size,
                whole_allocated=physical_month.stat().st_blocks * 512,
                working_payload=saved["written_payload_bytes"],
                working_controls=controls,
                working_replaced_or_created=sum(x[2] for x in added.values()),
                working_retained=sum(x[2] for x in after.values()),
                files_replaced_or_created=len(added),
                working_part_count=len(physical(target)),
            )
        )
        before = after
    assert not added
    record_property("cost", measures)


def test_usage_failure_and_input_drift(target, month):
    day = month.head(DAY)
    pin = day_batch_sha256([day], **SCOPE)
    for bad in (day.with_columns(volume=pl.col("volume") + 0.01), newer(day)):
        with pytest.raises(ValueError):
            send(target, [bad], pin=pin)
    assert not reference_path(target).exists()
    with pytest.raises(ValueError):
        send(target, [day], guard=None)
    with pytest.raises(ValueError):
        send(target, [day], guard=lambda: False)
    info = send(target, [day])
    ref = reference_path(target)
    before = ref.read_bytes()
    body = json.loads(before)
    body["source_identity"]["month"] = "2024-01"
    ref.write_text(json.dumps(body))
    changed = ref.read_bytes()
    with pytest.raises(ValueError):
        send(target, [newer(day)], info["source_sha256"])
    assert ref.read_bytes() == changed
