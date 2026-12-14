"""Grouped readback on complete and interrupted private publications."""

from dataclasses import replace
import json
import polars as pl
import pytest
from stockagent.data.working_parquet import reference_path
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data_sync.desync_snapshots import SnapshotError
import test_binance_restore_scope as f
import test_binance_restore_gate as tests
from stockagent.data_sync import binance_restored_months as gate

DAY, month = f.DAY, f.month


def synthetic(frame, symbol):
    return frame.with_columns(
        symbol=pl.lit(symbol),
        archive_key=pl.col("archive_key").str.replace_all(
            f.SCOPE["symbol"], symbol, literal=True
        ),
    )


def write(path, symbol, frame, old=None):
    scope = {**f.SCOPE, "symbol": symbol}
    days = list(frame.iter_slices(DAY))
    original = old is None
    update = (
        days
        if original
        else [f.samples.newer(days[5]).with_columns(taker_buy_base_volume=pl.lit(-0.0))]
    )
    truth = frame if original else f._canonical_merge(frame, update)
    saved = f.working_trial.send(
        path, update, None if original else old.manifest, scope=scope
    )
    assert saved["missing_days"] == 0
    assert saved["written_partitions"] == (29 if original else 1)
    assert saved["reused_partitions"] == (0 if original else 28)
    before = reference_path(path).read_bytes()
    if not original:
        repeated = f.working_trial.send(
            path, update, saved["source_sha256"], scope=scope
        )
        assert (
            repeated["written_payload_bytes"] == 0 and not repeated["manifest_changed"]
        )
        assert before == reference_path(path).read_bytes()
    return gate.Month(
        **scope,
        reference=f.digest(before),
        manifest=saved["source_sha256"],
        ordered_values=tests.expected_values(truth, symbol),
        legacy=None,
    )


def series(
    root, patch, frame, *, count, schema, commit, spill, retain=True, next_schema=None
):
    opts = f.options(root, patch, schema, spill)
    source = root / "source"
    cold = root / "cold"
    old_pins = []
    new_pins = []
    for i in range(count):
        ticker = f"SYNTH{i:03}"
        path = source / f.relative(ticker)
        path.parent.mkdir(parents=True)
        old_pins.append(write(path, ticker, synthetic(frame, ticker)))
    base = f.packed.publish_packed_snapshot(cold, "demo", source, **opts)
    before = f.native.image(source) if retain else None
    for previous in old_pins:
        pin = write(
            previous.path(source),
            previous.symbol,
            synthetic(frame, previous.symbol),
            previous,
        )
        assert (
            pin.manifest != previous.manifest
            and pin.ordered_values != previous.ordered_values
        )
        new_pins.append(pin)
    if next_schema is not None:
        opts = f.options(root, patch, next_schema, spill)
    event = f.publish_next(cold, source, base, opts, patch, commit)
    state = "candidate_visible" if commit else "base_visible"
    requests = tuple(new_pins if commit else old_pins)
    wrong = tuple(old_pins if commit else new_pins)
    target = root / "restored"
    target.mkdir(mode=0o700)
    expected = f.native.image(source) if retain and commit else before
    return dict(
        cold=cold,
        event=event,
        source=source,
        target=target,
        expected=expected,
        state=state,
        pins=requests,
        wrong=wrong,
        scope=gate.scope_digest(event, state, requests),
    )


@pytest.mark.parametrize(
    "commit,schema,spill",
    [(False, 1, True), (False, 2, False), (True, 1, False), (True, 2, True)],
)
def test_whole_handoff(tmp_path, monkeypatch, month, commit, schema, spill):
    case = series(
        tmp_path, monkeypatch, month, count=2, schema=schema, commit=commit, spill=spill
    )
    state = case["state"]
    root = case["target"]
    pins = case["pins"]
    counts = []
    old = f.packed._iter_inventory

    def count(*a, **kw):
        counts.append(1)
        return old(*a, **kw)

    monkeypatch.setattr(f.packed, "_iter_inventory", count)
    for rejected in (case["wrong"], pins[::-1], pins[:1]):
        with pytest.raises(ValueError, match="scope binding"):
            tests.exercise(case, rejected, state=state, expected=case["scope"])
    assert not counts and not list(root.iterdir())
    checkpoints = []
    receipt = tests.exercise(
        case,
        pins,
        state=state,
        expected=case["scope"],
        guard=lambda: checkpoints.append(1),
    )
    assert len(counts) == 1 and len(checkpoints) == 4
    assert receipt["verified_rows"] == 2 * 29 * DAY
    assert receipt["tree"]["state"] == state and receipt["scope"] == case["scope"]
    assert all(r["legacy"] is None for r in receipt["selected"])
    assert f.native.image(root) == case["expected"]
    for pin in pins:
        a = f.read_both(pin.path(root))
        assert tests.expected_values(a, pin.symbol) == pin.ordered_values
    with pytest.raises(ValueError, match="working reference digest"):
        tests.exercise(case, (pins[0], case["wrong"][1]), state=state, build=False)
    with pytest.raises(ValueError, match="approved row values"):
        tests.exercise(
            case,
            (pins[0], replace(pins[1], ordered_values=case["wrong"][1].ordered_values)),
            state=state,
            build=False,
        )
    assert f.native.image(root) == case["expected"]
    print(
        "GROUP",
        json.dumps(
            dict(
                schema=schema,
                spill=spill,
                state=state,
                readbacks=2,
                rows=receipt["verified_rows"],
                files=receipt["tree"]["files"],
                checks=len(checkpoints),
                hashes=[p.ordered_values for p in pins],
            ),
            sort_keys=True,
        ),
        flush=True,
    )


@pytest.mark.parametrize(
    "fault",
    ["start", "owner", "reference", "first", "head", "cold", "during", "late-scope"],
)
def test_stop_before_return(tmp_path, monkeypatch, month, fault):
    case = f.build(tmp_path, monkeypatch, month, spill=False)
    want = tests.approval(case)
    root = case["target"]
    ref = reference_path(want.path(root))
    head = case["cold"] / "heads/demo/owner.json"
    before = head.read_bytes()
    calls = []

    def touch(path):
        data = path.read_bytes()
        path.rename(tmp_path / "preserve")
        path.write_bytes(data)

    def guard():
        calls.append(len(calls) + 1)
        if fault == "start" and len(calls) == 1 or fault == "owner" and len(calls) == 3:
            raise InterruptedError("guard stopped")
        if fault == "reference" and len(calls) == 2:
            ref.rename(tmp_path / "withheld")
        if fault == "first" and len(calls) == 3:
            touch(ref)
        if fault == "head" and len(calls) == 3:
            touch(head)
        if fault == "cold" and len(calls) == 2:
            # Test only the private lock owner's head. This is deliberate drift.
            head.rename(tmp_path / "withheld")
        if fault == "late-scope" and len(calls) == 3:
            touch(want.path(root))

    if fault == "during":
        original = ParquetSource.iter_batches

        def changed(self, *a, **kw):
            for index, batch in enumerate(original(self, *a, **kw)):
                yield batch
                if index == 10:
                    touch(ref)

        monkeypatch.setattr(ParquetSource, "iter_batches", changed)
    with pytest.raises((SnapshotError, ValueError, OSError)) as exc:
        tests.exercise(case, want, guard=guard)
    if fault == "start":
        assert not any(root.iterdir()) and isinstance(exc.value, InterruptedError)
    elif fault == "owner":
        assert len(calls) == 3 and isinstance(exc.value, InterruptedError)
    elif fault in ("first", "late-scope"):
        assert "input changed" in str(exc.value) and len(calls) == 3
    elif fault == "during":
        assert len(calls) == 2 and "reference changed" in str(exc.value)
    elif fault == "head":
        assert len(calls) == 3 and "publication changed" in str(exc.value)
    elif fault == "reference":
        assert "reference missing" in str(exc.value)
    else:
        assert fault == "cold" and len(calls) == 3
    if fault != "cold":
        assert head.read_bytes() == before


@pytest.mark.parametrize(
    "start,options,commit,visible",
    [(1, 2, False, 1), (1, 2, True, 2), (2, 1, False, 2), (2, 1, True, 2)],
)
def test_chunk_enrollment_and_inheritance(
    tmp_path, monkeypatch, month, start, options, commit, visible
):
    # Omitting file_chunk_bytes on an existing v2 base inherits its
    # policy. This is not a supported request to downgrade the dataset.
    case = series(
        tmp_path,
        monkeypatch,
        month,
        count=1,
        schema=start,
        next_schema=options,
        commit=commit,
        spill=True,
    )
    (item,) = case["pins"]
    with f.native.guard(case["cold"]):
        base = f.packed.resolve_packed_snapshot_id(
            case["cold"], "demo", case["event"].old_id, require_objects=True
        )
        current = f.packed.resolve_latest_packed(
            case["cold"], "demo", require_objects=True
        )
        assert (
            base.manifest["schema_version"] == start
            and current.manifest["schema_version"] == visible
        )
        if visible == 2:
            assert current.manifest["archive"]["file_chunk_bytes"] == 32768
    row = tests.exercise(case, item, state=case["state"], expected=case["scope"])
    assert row["verified_day_values"] == 29 and not row["update_history_replayed"]
    assert row["tree"]["manifest_sha256"] == current.manifest_sha256
    assert f.native.image(case["target"]) == case["expected"]
    fresh = f.read_both(item.path(case["target"]))
    assert tests.expected_values(fresh, item.symbol) == item.ordered_values
    print(
        "SCHEMA",
        json.dumps(
            dict(
                start=start,
                chunk_requested=options == 2,
                committed=commit,
                visible=visible,
                monthly=item.ordered_values,
                days=row["verified_day_values"],
            ),
            sort_keys=True,
        ),
        flush=True,
    )
