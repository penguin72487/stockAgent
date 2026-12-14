"""Exact replay of an externally pinned plan for one closed UTC month."""

from hashlib import sha256
from inspect import Parameter, signature
from io import BytesIO
import json
from math import inf, nextafter
from struct import pack

import polars as pl
from polars.testing import assert_frame_equal
import pytest

from stockagent.data_sync import binance_closed_month as closed
from stockagent.data_sync.binance_day_replay import prepare, replay
import test_binance_closed_month as samples

# Register the existing module-scoped fixture with pytest, also for this file alone.
month = samples.month
DAY = samples.DAY
SCOPE = samples.SCOPE


def encode(table):
    stream = BytesIO()
    table.rechunk().write_parquet(stream, compression="zstd", compression_level=3)
    return stream.getvalue()


def digest(body):
    return sha256(body).hexdigest()


def exact(actual, expected):
    assert_frame_equal(actual, expected, check_exact=True)
    # Numeric equality alone does not distinguish positive and negative zero.
    for name, dtype in expected.schema.items():
        if dtype == pl.Float64:
            fmt = f">{expected.height}d"
            assert pack(fmt, *actual[name].to_list()) == pack(
                fmt, *expected[name].to_list()
            )


@pytest.fixture(scope="module")
def original(month):
    base, day = encode(month), encode(month.head(DAY))
    plan = prepare(base, day, month, **SCOPE)
    return base, day, plan, digest(plan)


def test_requires_external_pin_and_explicit_scope():
    for api, keys in ((prepare, SCOPE), (replay, (*SCOPE, "plan_sha256"))):
        for key in keys:
            parameter = signature(api).parameters[key]
            assert parameter.kind is Parameter.KEYWORD_ONLY
            assert parameter.default is Parameter.empty


@pytest.mark.parametrize(
    "offset", [0, 14 * DAY, 28 * DAY], ids=["first", "middle", "leap-day"]
)
@pytest.mark.parametrize("missing", [True, False], ids=["late", "correction"])
def test_day_position_and_candle_bits(month, offset, missing):
    before, day, after = (
        month.head(offset),
        month.slice(offset, DAY),
        month.slice(offset + DAY),
    )
    if missing:
        base = pl.concat([before, after])
        expected = month
    else:
        base = month
        day = samples.newer(day).with_columns(
            volume=pl.lit(nextafter(20.0, inf)), taker_buy_base_volume=pl.lit(-0.0)
        )
        expected = pl.concat([before, day, after])
    a, b = encode(base), encode(day)
    plan = prepare(a, b, expected, **SCOPE)
    assert json.loads(plan)["offset"] == offset
    exact(replay(a, b, plan, plan_sha256=digest(plan), **SCOPE), expected)


def test_repeat_uses_verified_plan_without_full_grid_or_sort(
    original, month, monkeypatch
):
    base, day, plan, pin = original
    audit = closed.compare_month(month, month, **SCOPE)
    fields = json.loads(plan)
    assert fields["ordered_values_sha256"] == audit["ordered_values_sha256"]
    for name, data in (("base", base), ("daily", day)):
        assert fields[name] == {"bytes": len(data), "sha256": digest(data)}
    assert prepare(base, day, month, **SCOPE) == plan

    def unexpected(*_args, **_kwargs):
        pytest.fail("repeated full validation or sort")

    for name in ("_grid", "splice_day", "compare_month"):
        monkeypatch.setattr(closed, name, unexpected)
    monkeypatch.setattr(pl.DataFrame, "sort", unexpected)
    for _ in range(2):
        exact(replay(base, day, plan, plan_sha256=pin, **SCOPE), month)


def test_prepare_rejects_conflict_wrong_reference_and_grid(original, month):
    base, day, _, _ = original
    first = month.head(DAY)
    signed = first.with_columns(taker_buy_base_volume=pl.lit(-0.0))
    for invalid in (
        signed,
        first.reverse(),
        first.head(DAY - 1),
        month.slice(1, DAY),
        samples.newer(first).with_columns(available_at_utc=pl.lit(samples.EARLIER)),
    ):
        with pytest.raises(ValueError):
            prepare(base, encode(invalid), month, **SCOPE)
    for wrong in (
        month.reverse(),
        month.select(month.columns[::-1]),
        month.with_columns(taker_buy_base_volume=pl.lit(-0.0)),
        month.with_columns(ignore=pl.lit("other")),
    ):
        with pytest.raises(ValueError):
            prepare(base, day, wrong, **SCOPE)
    with pytest.raises(ValueError):
        prepare(encode(month.head(month.height - DAY)), day, month, **SCOPE)


def test_wrong_inputs_pins_scope_and_environment_fail_before_decode(
    original, month, monkeypatch
):
    base, day, plan, pin = original
    replacement = encode(samples.newer(month.head(DAY)))

    def changed(blob):
        return blob[:-1] + bytes([blob[-1] ^ 1])

    def unexpected(*_args, **_kwargs):
        pytest.fail("decoded before checking trusted input")

    monkeypatch.setattr(pl, "read_parquet", unexpected)
    for x, y, z, trust in (
        (changed(base), day, plan, pin),
        (base, changed(day), plan, pin),
        (base[:-1], day, plan, pin),
        (base, day[:-1], plan, pin),
        (base, replacement, plan, pin),
        (day, base, plan, pin),
        (bytearray(base), day, plan, pin),
        (base, day, changed(plan), pin),
        (base, day, plan, digest(day)),
        (base, day, plan, "A" * 64),
    ):
        with pytest.raises(ValueError):
            replay(x, y, z, plan_sha256=trust, **SCOPE)
    for scope in (SCOPE | {"symbol": "BTCUSDT"}, SCOPE | {"month": "2024-03"}):
        with pytest.raises(ValueError):
            replay(base, day, plan, plan_sha256=pin, **scope)
    with monkeypatch.context() as swap:
        swap.setattr(pl, "__version__", "different-build")
        with pytest.raises(ValueError):
            replay(base, day, plan, plan_sha256=pin, **SCOPE)
    monkeypatch.setattr(
        pl,
        "thread_pool_size",
        lambda: json.loads(plan)["environment"]["polars_threads"] + 1,
    )
    with pytest.raises(ValueError):
        replay(base, day, plan, plan_sha256=pin, **SCOPE)


def test_independently_pinned_but_incompatible_plan(original):
    base, day, plan, _ = original
    fields = json.loads(plan)
    for changes in (
        {"offset": True},
        {"offset": DAY},
        {"base_rows": 28 * DAY},
        {"schema_sha256": "0" * 64},
        {"protocol": "obsolete"},
        {"extra": None},
    ):
        invalid = json.dumps(
            fields | changes, sort_keys=True, separators=(",", ":")
        ).encode()
        with pytest.raises(ValueError):
            replay(base, day, invalid, plan_sha256=digest(invalid), **SCOPE)
    for invalid in (b"{", b'{"offset":0,' + plan[1:], plan + b" " * 4096):
        with pytest.raises(ValueError):
            replay(base, day, invalid, plan_sha256=digest(invalid), **SCOPE)
