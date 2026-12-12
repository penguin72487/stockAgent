"""Lossless CPU transport must reconstruct the exact dense source tape."""
from dataclasses import fields, replace
from types import SimpleNamespace

import pytest
import torch

from stockagent.training.day_trade_carry_bridge import (
    PackedDayTradeCarrySession,
    PreparedDayTradeCarryBatch,
    PreparedDayTradeCarrySource,
    _stack_transport_tensors,
)


def _assert_same_bits(actual, expected):
    torch.testing.assert_close(
        actual.view(torch.int64), expected.view(torch.int64), rtol=0, atol=0,
    )


def _packed(day, events, *, terminal):
    symbols = 3
    vector = torch.tensor([100., -0., float("nan")], dtype=torch.float64)
    values = {
        field.name: vector.clone()
        for field in fields(PackedDayTradeCarrySession)
        if field.name not in {
            "day", "marks", "exit_flat", "exit_price", "exit_capacity",
            "terminal_liquidation_price", "entry_path", "stop_hits",
            "short_limit_up_penalty_per_share",
        }
    }
    # Noncontiguous views, empty days and unequal event counts are legitimate
    # source representations. Transport may change their layout only.
    prices = torch.arange(events * 2, dtype=torch.float64)[::2]
    if events:
        prices[0] = -0.
    return PackedDayTradeCarrySession(
        day=day, **values,
        marks=torch.arange(symbols * 540, dtype=torch.float64).reshape(symbols, 540)[:, ::2],
        exit_flat=torch.arange(events * 2, dtype=torch.int64)[::2],
        exit_price=prices,
        exit_capacity=torch.arange(events * 2, dtype=torch.float64)[::2],
        terminal_liquidation_price=vector.clone() if terminal else None,
        short_limit_up_penalty_per_share=torch.tensor([0., 7.7, -0.], dtype=torch.float64),
    )


@pytest.mark.parametrize("event_compression", [False, True])
@pytest.mark.parametrize("terminal", [False, True])
@pytest.mark.parametrize("block_rows", [0, 1, 2, 16])
def test_packed_transport_preserves_every_source_byte_and_dense_cell(
    event_compression, terminal, block_rows,
):
    sources = tuple(
        _packed(730000 + i, n, terminal=terminal)
        for i, n in enumerate([0, 3, 7, 4])
    )
    before = [
        {f.name: getattr(s, f.name).clone() for f in fields(s)
         if isinstance(getattr(s, f.name), torch.Tensor)}
        for s in sources
    ]
    batch = PreparedDayTradeCarryBatch.from_packed_sessions(
        sources, len(sources), event_compression=event_compression,
    )
    assert batch.count == 4 and batch.event_compression == event_compression
    assert batch.tensors["_transport_exit_flat"].shape == (4, 8)
    rebuilt_sessions = batch.sessions(torch.device("cpu"), transport_block_rows=block_rows)
    for index, (source, rebuilt) in enumerate(zip(sources, rebuilt_sessions, strict=True)):
        for name, original in before[index].items():
            _assert_same_bits(getattr(source, name), original)
            if not name.startswith("exit_"):
                _assert_same_bits(getattr(rebuilt, name), original.contiguous())
        expected_prices = torch.full((3 * 270 * 2,), float("nan"), dtype=torch.float64)
        expected_capacity = torch.zeros_like(expected_prices)
        expected_prices[source.exit_flat] = source.exit_price
        expected_capacity[source.exit_flat] = source.exit_capacity
        _assert_same_bits(rebuilt.exit_prices.reshape(-1), expected_prices)
        _assert_same_bits(rebuilt.exit_capacity.reshape(-1), expected_capacity)
    # Batch storage is independently owned: consumers cannot mutate the cache.
    batch.tensors["official_open"][0, 0] = 999.
    assert sources[0].official_open[0] == 100.


def test_transport_padding_keeps_autograd_for_non_source_tensors():
    first = torch.tensor([2., 3.], dtype=torch.float64, requires_grad=True)
    second = torch.tensor([4.], dtype=torch.float64, requires_grad=True)
    result = _stack_transport_tensors((first, second), padded_columns=4)
    result.sum().backward()
    torch.testing.assert_close(first.grad, torch.ones_like(first))
    torch.testing.assert_close(second.grad, torch.ones_like(second))


def test_transport_rejects_invalid_event_indices():
    source = _packed(730000, 3, terminal=False)
    bad = replace(source, exit_flat=torch.tensor([-1, 0, 3]))
    with pytest.raises(ValueError, match="invalid lossless"):
        PreparedDayTradeCarryBatch.from_packed_sessions((bad,), 1, event_compression=True)


def test_formal_history_single_real_row_uses_selected_packed_loader(monkeypatch):
    """Full-minute reporting disables event compression, including at a short batch end."""
    monkeypatch.setenv("STOCKAGENT_DAY_TRADE_SPARSE_EVENTS", "0")
    monkeypatch.setenv("STOCKAGENT_DAY_TRADE_PREPARED_CACHE_BYTES", "0")
    packed = _packed(739800, 3, terminal=True)
    dense = PreparedDayTradeCarryBatch.from_packed_sessions(
        (packed,), 1, event_compression=False,
    ).sessions(torch.device("cpu"))[0]
    calls = []

    def load_dense(row):
        calls.append(("dense", row))
        return dense

    def load_packed(row):
        calls.append(("packed", row))
        return packed

    class Split(SimpleNamespace):
        def __len__(self):
            return len(self._valid_indices_cpu)

    source = PreparedDayTradeCarrySource((), ("2330", "2454", "2317"), "formal-history-singleton",
        session_days=(packed.day,), session_loader=load_dense, packed_session_loader=load_packed)
    split = Split(execution_mode="tw_day_trade", features=torch.zeros((1, 3, 1)),
                  _valid_indices_cpu=torch.tensor([0, 0]), sample_mask=torch.tensor([True, False]),
                  symbol_indices=None)
    batch = source.prepare_batch(split, 0, 2, event_compression=False)
    assert calls == [("packed", 0)]
    assert batch.packed_transport and batch.count == 1 and batch.days == (packed.day,)
    rebuilt, = batch.sessions(torch.device("cpu"))
    _assert_same_bits(rebuilt.exit_prices, dense.exit_prices)
    _assert_same_bits(rebuilt.exit_capacity, dense.exit_capacity)
    _assert_same_bits(rebuilt.marks, dense.marks)


@pytest.mark.parametrize("invalid", [
    torch.zeros(2, dtype=torch.float64),
    torch.zeros(3, dtype=torch.float32),
    torch.tensor([0., -1., 0.], dtype=torch.float64),
    torch.tensor([0., float("nan"), 0.], dtype=torch.float64),
    torch.tensor([0., float("inf"), 0.], dtype=torch.float64),
])
def test_packed_transport_rejects_invalid_short_limit_up_penalty(invalid):
    source = replace(_packed(730000, 3, terminal=False),
                     short_limit_up_penalty_per_share=invalid)
    with pytest.raises(ValueError, match="invalid short limit-up penalty transport"):
        PreparedDayTradeCarryBatch.from_packed_sessions((source,), 1, event_compression=False)


def test_packed_transport_preserves_absent_penalty_and_rejects_mixed_policy():
    with_penalty = _packed(730000, 3, terminal=False)
    without = replace(with_penalty, short_limit_up_penalty_per_share=None)
    batch = PreparedDayTradeCarryBatch.from_packed_sessions((without,), 1, event_compression=False)
    assert batch.sessions(torch.device("cpu"))[0].short_limit_up_penalty_per_share is None
    with pytest.raises(ValueError, match="mixes entry remainder policies"):
        PreparedDayTradeCarryBatch.from_packed_sessions((without, with_penalty), 2,
                                                       event_compression=False)


def test_blocked_transport_rejects_negative_budget_and_preserves_source_autograd():
    sources = tuple(_packed(730000+i, 3, terminal=False) for i in range(2))
    for source in sources:
        source.exit_price.requires_grad_()
    batch = PreparedDayTradeCarryBatch.from_packed_sessions(sources, 2, event_compression=False)
    with pytest.raises(ValueError, match="non-negative"):
        batch.sessions(torch.device("cpu"), transport_block_rows=-1)
    # Differentiable non-source payloads retain the original tensor/autograd
    # path even when a bounded immutable transport budget is requested.
    rebuilt = batch.sessions(torch.device("cpu"), transport_block_rows=1)
    sum(torch.nan_to_num(s.exit_prices).sum() for s in rebuilt).backward()
    for source in sources:
        torch.testing.assert_close(source.exit_price.grad, torch.ones_like(source.exit_price))


@pytest.mark.parametrize("packed", [False, True])
def test_staging_row_slices_reuse_exact_source_views_and_calendar(packed):
    sources = tuple(_packed(730000+i, i+1, terminal=True) for i in range(4))
    full = PreparedDayTradeCarryBatch.from_packed_sessions(sources, 4, event_compression=False)
    if not packed:
        full = PreparedDayTradeCarryBatch.from_sessions(full.sessions(torch.device("cpu")), 4)
    sliced = full.row_slice(1, 3)
    assert sliced.days == full.days[1:3] and sliced.count == 2
    assert sliced.packed_transport == full.packed_transport
    for name, tensor in sliced.tensors.items():
        assert tensor.untyped_storage().data_ptr() == full.tensors[name].untyped_storage().data_ptr()
        _assert_same_bits(tensor, full.tensors[name][1:3])
    for begin, end in [(-1, 1), (1, 1), (0, 5)]:
        with pytest.raises(ValueError, match="real-row interval"):
            full.row_slice(begin, end)
