"""Exact compatibility with the scalar row contract, including uncommon text."""

from hashlib import sha256
import polars as pl
import pytest
import test_binance_closed_month as fixture
from stockagent.data_sync import binance_closed_month as original
from stockagent.data_sync import binance_restored_months as gate

DAY, month = fixture.DAY, fixture.month


def _oracle(frame):
    result = sha256()
    for row in frame.iter_rows():
        expected = original._json(row[11:])
        result.update(original._NUMBERS.pack(*row[:11]))
        result.update(len(expected).to_bytes(4, "big") + expected)
    return result.hexdigest()


@pytest.mark.parametrize(
    "kind",
    (
        "standard",
        "split",
        "signed-zero",
        "wide-integer",
        "text",
        "unicode",
        "nonuniform",
        "large",
        "negative",
        "vary",
    ),
)
def test_binary_contract(kind, month, monkeypatch):
    frame = month.head(DAY)
    index = pl.int_range(0, pl.len(), dtype=pl.Int64)
    if kind == "split":
        frame = pl.concat([frame.slice(i, 7) for i in range(0, DAY, 7)], rechunk=False)
        assert frame.n_chunks() > 1
    if kind == "signed-zero":
        frame = frame.with_columns(
            taker_buy_quote_volume=pl.when(index % 2 == 0).then(-0.0).otherwise(0.0)
        )
    if kind == "wide-integer":
        frame = frame.with_columns(
            trade_count=pl.lit(2**63 - 1, dtype=pl.Int64) - index
        )
    if kind == "text":
        frame = frame.with_columns(ignore=pl.lit('value\\x\\t"\n\0'))
    if kind == "unicode":
        frame = frame.with_columns(
            ignore=pl.lit("測試 €"), archive_etag=pl.lit("封存-Ø")
        )
    if kind == "nonuniform":
        frame = frame.with_columns(ignore=(index % 17).cast(pl.String))
    if kind == "large":
        frame = frame.with_columns(ignore=pl.lit("保留" * 300))
    if kind == "negative":
        frame = frame.with_columns(
            open=pl.lit(-1.0), low=pl.lit(-3.0), taker_buy_base_volume=pl.lit(-1e-304)
        )
    if kind == "vary":
        frame = frame.with_columns(
            volume=index.cast(pl.Float64) / 101.0,
            quote_volume=index.cast(pl.Float64) * 1e100,
            trade_count=index * 7,
        )
    first, _ = original._period(**fixture.SCOPE)
    original._layout(frame, (DAY,))
    original._grid(frame, first, fixture.SCOPE["symbol"])
    truth = _oracle(frame)
    old = gate._scalar_day
    seen = []

    def fallback(*a):
        seen.append(1)
        return old(*a)

    monkeypatch.setattr(gate, "_scalar_day", fallback)
    actual = sha256()
    gate._add_day(actual, frame)
    assert actual.hexdigest() == truth
    assert seen == ([1] if kind in ("large", "nonuniform") else [])


def test_real_selector_rechecks_day_on_column_path(month):
    class Mock:
        @property
        def manifest(self):
            return dict(
                members=[
                    {"values_sha256": gate.table_content_sha256(x.to_arrow())}
                    for x in self.frame.iter_slices(DAY)
                ]
            )

        def iter_batches(self, **kw):
            yield from self.frame.to_arrow().to_batches(max_chunksize=211)

    data = Mock()
    first, n = original._period(**fixture.SCOPE)
    origin = original.compare_month(month, month, **fixture.SCOPE)
    spec = gate.Month(
        **fixture.SCOPE,
        reference="a" * 64,
        manifest="b" * 64,
        legacy=None,
        ordered_values=origin["ordered_values_sha256"],
    )
    data.frame = month
    assert gate._stream(data, spec, first, n) == spec.ordered_values
    data.frame = month.with_columns(
        archive_etag=pl.when(pl.int_range(0, pl.len()) == 1)
        .then(pl.lit("drift"))
        .otherwise(pl.col("archive_etag"))
    )
    with pytest.raises(ValueError, match="mixed_source_metadata"):
        gate._stream(data, spec, first, n)
    data.frame = month.with_columns(taker_buy_base_volume=pl.lit(-0.0))
    assert gate._stream(data, spec, first, n) != spec.ordered_values
    data.frame = month.with_columns(volume=pl.lit(float("nan")))
    with pytest.raises(ValueError, match="nonfinite_or_invalid_ohlcv"):
        gate._stream(data, spec, first, n)
