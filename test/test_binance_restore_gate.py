"""Managed-month integrity at a physical restore boundary. Entirely synthetic."""

from dataclasses import replace
import json
import polars as pl
import pytest
from stockagent.data.working_parquet import reference_path
from stockagent.data.partitioned_parquet import ParquetSource, manifest_path
from stockagent.data_sync.binance_closed_month import compare_month
import test_binance_restore_scope as fixture
from stockagent.data_sync import binance_restored_months as gate

month, SCOPE, DAY = fixture.month, fixture.SCOPE, fixture.DAY


def expected_values(frame, symbol=SCOPE["symbol"]):
    return compare_month(frame, frame, month=SCOPE["month"], symbol=symbol)[
        "ordered_values_sha256"
    ]


def approval(case, *, truth=None):
    return gate.Month(
        **case["scope"],
        reference=fixture.digest(case["ref"]),
        manifest=case["working"]["source_sha256"],
        ordered_values=expected_values(case["expected"] if truth is None else truth),
        legacy=fixture.digest(case["original"]),
    )


def exercise(
    case,
    request,
    *,
    build=True,
    stream=True,
    guard=lambda: None,
    expected=None,
    state="candidate_visible",
):
    requests = request if type(request) is tuple else (request,)
    bound = (
        gate.scope_digest(case["event"], state, requests)
        if expected is None
        else expected
    )
    with fixture.native.guard(case["cold"]):
        return gate.verify_selected(
            case["cold"],
            case["event"],
            case["target"],
            requests,
            state=state,
            expected_scope=bound,
            build=build,
            stream=stream,
            guard=guard,
        )


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("no_reference", "working reference missing"),
        ("old_pointer", "working reference digest"),
        ("bad_count", "working reference digest"),
        ("partial", "full month accounting"),
    ],
)
def test_transport_can_succeed_with_wrong_month(
    tmp_path, monkeypatch, month, fault, reason
):
    case = fixture.build(tmp_path, monkeypatch, month, fault=fault)
    want = approval(case, truth=month if fault == "partial" else None)
    with pytest.raises(ValueError, match=reason):
        exercise(case, want)
    assert fixture.native.image(case["source"]) == fixture.native.image(case["target"])
    if fault == "bad_count":
        ref = reference_path(want.path(case["target"]))
        # Even authenticating a malformed reference cannot exempt accounting.
        with pytest.raises(ValueError, match="full month accounting"):
            exercise(
                case,
                replace(want, reference=fixture.digest(ref.read_bytes())),
                build=False,
            )


@pytest.mark.parametrize("schema,spill,fault", [(1, False, "clean"), (2, True, "late")])
def test_recovered_grid_and_identity(
    tmp_path, monkeypatch, month, schema, spill, fault
):
    case = fixture.build(
        tmp_path, monkeypatch, month, fault=fault, schema=schema, spill=spill
    )
    pin = approval(case)
    checks = []
    decoders = []
    original = fixture.packed._iter_inventory

    def counted(*args, **kw):
        decoders.append(1)
        return original(*args, **kw)

    monkeypatch.setattr(fixture.packed, "_iter_inventory", counted)
    result = exercise(case, pin, guard=lambda: checks.append(1))
    assert len(decoders) == 1 and len(checks) == 3
    assert result["tree"]["scratch_created"]
    other = exercise(case, pin, stream=False, build=False)
    assert len(decoders) == 2 and not other["tree"]["scratch_created"]
    other["tree"]["scratch_created"] = True
    assert result == other
    assert result["verified_rows"] == 29 * DAY and result["selected"][0]["days"] == 29
    assert (
        not result["deployment_approved"]
        and not result["retirement_approved"]
        and not result["upstream_authenticated"]
    )
    assert all(
        not result["tree"][k]
        for k in ("durability_confirmed", "transport_confirmed", "retry_authorized")
    )
    assert fixture.native.image(case["target"]) == fixture.native.image(case["source"])
    p = pin.path(case["target"])
    actual = fixture.read_both(p)
    assert expected_values(actual) == pin.ordered_values
    assert actual.equals(case["expected"]) and not actual.equals(month)
    if schema == 1:
        # Separate value approval must notice a change in the sign bit of zero.
        truth = case["expected"].with_columns(taker_buy_base_volume=pl.lit(0.0))
        assert truth.equals(actual) and expected_values(truth) != pin.ordered_values
        with pytest.raises(ValueError, match="approved row values"):
            exercise(
                case, replace(pin, ordered_values=expected_values(truth)), build=False
            )
    print(
        "ACCEPTED_TEST",
        json.dumps(
            dict(
                schema=schema,
                spill=spill,
                fault=fault,
                rows=result["verified_rows"],
                files=result["tree"]["files"],
                bytes=result["tree"]["logical_bytes"],
                monthly=pin.ordered_values,
                original_kept=fixture.digest(p.read_bytes()) == pin.legacy,
            ),
            sort_keys=True,
        ),
        flush=True,
    )


def test_approval_and_archived_selection(tmp_path, monkeypatch, month):
    case = fixture.build(tmp_path, monkeypatch, month)
    expected = approval(case)
    root = case["source"]
    path = expected.path(root)
    altered = "f" * 64
    with pytest.raises(ValueError, match="selected manifest"):
        gate._audit_month(root, replace(expected, manifest=altered), stream=True)
    with pytest.raises(ValueError, match="legacy mismatch"):
        gate._audit_month(root, replace(expected, legacy=altered), stream=True)
    with pytest.raises(ValueError, match="legacy mismatch"):
        gate._audit_month(root, replace(expected, legacy=None), stream=True)
    with pytest.raises(ValueError, match="scope binding"):
        exercise(case, expected, expected=altered)
    with pytest.raises(ValueError, match="duplicate month"):
        exercise(case, (expected, expected))
    with pytest.raises(ValueError, match="visible generation"):
        exercise(case, expected, state="base_visible")
    with pytest.raises(ValueError, match="owner guard"):
        exercise(case, expected, guard=lambda: True)
    assert not list(case["target"].iterdir())
    for kwargs in [
        dict(month="2024-13"),
        dict(symbol="../x"),
        dict(legacy=""),
        dict(reference=False),
        dict(ordered_values="a" * 63),
    ]:
        with pytest.raises(ValueError):
            replace(expected, **kwargs)
    with ParquetSource(path, verify_cache=False) as src:
        member = src.members[-1]
    member.rename(tmp_path / "retained-last-day")
    with pytest.raises((FileNotFoundError, ValueError)):
        gate._audit_month(root, expected, stream=True)
    (tmp_path / "retained-last-day").rename(member)
    path.rename(tmp_path / "retained-legacy")
    with pytest.raises(ValueError, match="missing legacy"):
        gate._audit_month(root, expected, stream=True)
    (tmp_path / "retained-legacy").rename(path)
    manifest_path(path).write_bytes(b"{}")
    with pytest.raises(ValueError, match="ambiguous month"):
        gate._audit_month(root, expected, stream=True)


def test_partial_arrow_batches(month):
    # Use deliberately unaligned boundaries in addition to real Parquet reads.
    table = month.head(2 * DAY).to_arrow()
    claims = [
        {"values_sha256": gate.table_content_sha256(table.slice(i * DAY, DAY))}
        for i in range(2)
    ]
    days = list(gate._one_day(table.to_batches(max_chunksize=233), claims))
    assert len(days) == 2 and pl.concat(days).equals(month.head(2 * DAY))
    with pytest.raises(ValueError, match="incomplete day"):
        list(
            gate._one_day(
                table.slice(0, 2 * DAY - 1).to_batches(max_chunksize=233), claims
            )
        )
    with pytest.raises(ValueError, match="batch size"):
        list(gate._one_day([table.combine_chunks().to_batches()[0]], claims))
