from datetime import timedelta

import pytest
import torch
from torch._dynamo.exc import FailOnRecompileLimitHit

from stockagent.backtest import tw_futures_portfolio as ledger
from stockagent.training.trainer import _Rank0StorePhase, _final_fold_artifact_phase


def test_final_report_reuses_cached_graph_but_executes_unseen_guard_without_compiling():
    compile_calls = []

    def backend(module, args):
        compile_calls.append(1)
        return module.forward

    def payoff(q):
        return q.square().sum()

    compiled = torch.compile(payoff, backend=backend, dynamic=False, fullgraph=True)
    phase = _Rank0StorePhase("final_fold_artifacts", timedelta(seconds=1), False)
    a, b = torch.arange(3.), torch.arange(4.)
    with torch._dynamo.config.patch(recompile_limit=1):
        torch.testing.assert_close(compiled(a), payoff(a))
        with _final_fold_artifact_phase(phase, dated_futures_cuda=True):
            torch.testing.assert_close(compiled(a), payoff(a))
            torch.testing.assert_close(compiled(b), payoff(b))
        assert len(compile_calls) == 1
        with pytest.raises(FailOnRecompileLimitHit):
            compiled(b)
        with pytest.raises(RuntimeError, match="final_fold_artifacts.*missing settlement") as failure:
            with _final_fold_artifact_phase(phase, dated_futures_cuda=True):
                raise ValueError("missing settlement")
        assert type(failure.value.__cause__) is ValueError


@pytest.mark.parametrize("whole", [True, False])
def test_exhausted_axes_use_exact_eager_and_keep_gradient(monkeypatch, whole):
    attempts = []
    def compile_stub(fn, **options):
        def exhausted(*args, **kwargs):
            attempts.append(1)
            raise FailOnRecompileLimitHit("guard budget")
        return exhausted
    monkeypatch.setattr(torch, "compile", compile_stub)
    ledger._compiled_margin_position_axes.cache_clear()
    try:
        projection = ledger._compiled_margin_position_axes(whole, True, False, False, True)
        x = torch.zeros(2, ledger.margin.MARGIN_MULTI_LIMIT_EXECUTION_WIDTH)
        x[:,ledger.margin.SECOND_POSITION_UNIT] = 1.
        x[:,ledger.margin.SECOND_POSITION_GROUP] = torch.arange(2)
        x[:,ledger.margin.SECOND_POSITION_LIMIT] = torch.tensor([2.,9.])
        a = torch.tensor([4,4]) if whole else torch.tensor([4.,4.],requires_grad=True)
        b = torch.zeros_like(a)
        kw = dict(execution_row=x, position_group=torch.zeros(2,dtype=torch.long),
                  position_units=torch.ones(2),group_limits=torch.tensor([7.,0.]),close_capacity=torch.ones_like(a),
                  whole_contracts=whole, secondary_axes=ledger._margin_position_axes_metadata(x)[-2:])
        ref = ledger._project_margin_position_limit_axes_eager(a,b,**kw)
        for _ in range(2):
            result = projection(a,b,**kw)
            for actual, expected in zip(result,ref,strict=True):
                torch.testing.assert_close(actual,expected,rtol=0,atol=0)
            if not whole:
                grad, = torch.autograd.grad(result[0].sum(),a)
                expected_grad, = torch.autograd.grad(ref[0].sum(),a,retain_graph=True)
                torch.testing.assert_close(grad,expected_grad,rtol=0,atol=0)
        assert len(attempts) == 1
    finally:
        ledger._compiled_margin_position_axes.cache_clear()


def test_unrelated_kernel_error_propagates(monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("invalid account input")
    monkeypatch.setattr(torch,"compile",lambda *args,**kw:broken)
    ledger._compiled_margin_position_axes.cache_clear()
    try:
        with pytest.raises(RuntimeError,match="invalid account input"):
            ledger._compiled_margin_position_axes(True,False,False,False,False)()
    finally:
        ledger._compiled_margin_position_axes.cache_clear()
