"""Whole-account metrics and bounded-memory return adjoints.

Single-metric objectives are independent experiments. Complete configured annual
accounts retain their resets and date weights; batches are never treated as
independent Sharpe or drawdown observations. Only return vectors cross ranks.
The existing physical ledger and its declared truncated surrogate VJP remain
the authoritative forward/backward implementation.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import numpy as np
import torch
from torch import Tensor
import torch.distributed as dist

from stockagent.config import FUTURES_MARKET_GROWTH_OBJECTIVES
from stockagent.training.multiobjective import (
    MULTIOBJECTIVE_OBJECTIVES, TASK_OBJECTIVES, multiobjective_contract,
)


RETURN_ADJOINT_ABI = "annual_single_metric_return_adjoint_v3"
TRAJECTORY_OBJECTIVES = frozenset({
    "trajectory_sharpe", "trajectory_return", "trajectory_sortino", "trajectory_mdd",
    "trajectory_calmar",
})
RETURN_ADJOINT_OBJECTIVES = TRAJECTORY_OBJECTIVES | MULTIOBJECTIVE_OBJECTIVES | FUTURES_MARKET_GROWTH_OBJECTIVES
RATIO_VARIANCE_EPS = 1e-8
CALMAR_DRAWDOWN_EPS = 1e-8
REPLAY_ABSOLUTE_TOLERANCE = 1e-9
MARKET_REQUEST_REPLAY_TOLERANCE = 5e-7
TX_CORRELATION_WEIGHT = 0.25
TX_DOWNSIDE_WEIGHT = 0.25
TX_DOWNSIDE_HORIZONS = (5, 63)
TX_WORST_REGIME_WEIGHT = 0.5
TX_STRESS_SHORTFALL_WEIGHT = 0.5
TX_MAX_LOG_DRAWDOWN_WEIGHT = 0.5


def return_adjoint_contract(objective: str, *, dated_futures: bool = False, record_log_gradient: bool = False,
                            mgda_refresh_interval: int = 1, recorded_market_packet: bool = False) -> dict:
    if recorded_market_packet and (not dated_futures or objective != "trajectory_mgda_l2_parameter"):
        raise ValueError("fixed market packet replay requires dated futures parameter MGDA")
    if record_log_gradient and not (dated_futures and objective == "trajectory_mgda_l2_parameter"):
        raise ValueError("the joint log gradient requires dated futures parameter-space Unit MGDA")
    if objective in FUTURES_MARKET_GROWTH_OBJECTIVES:
        if not dated_futures:
            raise ValueError("market-independent growth requires a dated physical futures account")
        multihorizon = objective in {"trajectory_tx_multihorizon_growth", "trajectory_tx_regime_growth"}
        contract = {
            "abi": "dated_tx_market_growth_v1", "objective": objective,
            "scope": "one_continuous_fee_net_decision_trajectory_including_account_event_credit",
            "market_factor": "observed_tx_front_rolling_1x_gross_simple_daily_returns",
            "correlation_squared_weight": TX_CORRELATION_WEIGHT, "daily_variance_floor": RATIO_VARIANCE_EPS,
            "downside_windows": list(TX_DOWNSIDE_HORIZONS) if multihorizon else [],
            "downside_annual_log_weight": TX_DOWNSIDE_WEIGHT if multihorizon else 0.,
            "model_forward_passes": 2, "validation": "same_objective_on_whole_validation_path",
            "backward": "record_then_one_verified_weighted_dated_ledger_vjp",
            "replay_absolute_tolerance": REPLAY_ABSOLUTE_TOLERANCE,
        }
        if objective == "trajectory_tx_regime_growth":
            contract.update(abi="dated_tx_worst_regime_growth_v1", worst_regime_weight=TX_WORST_REGIME_WEIGHT,
                            groups="observed_positive_negative_TX_sessions", flat_sessions="overall_mean",
                            missing_sign="overall_mean", tie_derivative="equal_split")
        if objective == "trajectory_tx_downside_shortfall":
            contract.update(abi="dated_tx_downside_shortfall_v1",
                            stress="squared_negative_realized_simple_TX_return_normalized_across_account",
                            stress_annual_shortfall_weight=TX_STRESS_SHORTFALL_WEIGHT,
                            max_log_drawdown_weight=TX_MAX_LOG_DRAWDOWN_WEIGHT,
                            drawdown_includes_initial_equity=True)
        return contract
    if dated_futures:
        if objective not in {"trajectory_mgda_l2_parameter", "trajectory_mgda_l2_return"}:
            raise ValueError("the dated futures adjoint requires Unit MGDA")
        contract = {
            **return_adjoint_contract(objective),
            "abi": "dated_futures_unit_mgda_decision_trajectory_v1",
            "scope": "one_continuous_training_account_over_chronological_decisions",
            "backward": "canonical_futures_detached_batch_surrogate_vjp",
            "account_event_credit": "canonical_decision_return_including_dated_trailing_credit",
            "reduction": "replicated_account_tape_then_globally_synchronized_parameter_vjps",
            "validation": "net_log_utility",
        }
        if record_log_gradient:
            contract.update(abi="dated_futures_unit_mgda_joint_log_record_v1", model_forward_passes=4,
                            engine="record_and_sync_log_vjp_then_replay_sharpe_sortino_calmar")
        if recorded_market_packet:
            contract["policy_replay"] = dict(abi="recorded_dated_market_packet_v1",
                request_absolute_tolerance=MARKET_REQUEST_REPLAY_TOLERANCE, visibility="exact",
                dated_return_absolute_tolerance=REPLAY_ABSOLUTE_TOLERANCE)
        if objective == "trajectory_mgda_l2_return":
            contract.update(abi="dated_futures_return_space_unit_mgda_v1", model_forward_passes=2,
                            record_engine="training_model_forward_then_grad_free_dated_account",
                            reduction="replicated_return_tape_then_one_synchronized_mixed_vjp")
        if mgda_refresh_interval != 1:
            from stockagent.training.multiobjective import PERIODIC_MGDA_ABI
            if objective != "trajectory_mgda_l2_parameter" or not record_log_gradient:
                raise ValueError("periodic geometry requires joint-log dated parameter Unit MGDA")
            contract.update(abi=PERIODIC_MGDA_ABI, refresh_interval=mgda_refresh_interval,
                            calibration_trajectory_passes=4, reuse_trajectory_passes=2,
                            model_forward_passes="four_on_calibration_two_on_reuse",
                            state="raw_coefficients_in_optimizer_param_group",
                            guarantee="current_common_descent_checked_only_on_full_parameter_solves")
        return contract
    if objective in MULTIOBJECTIVE_OBJECTIVES:
        return {**multiobjective_contract(objective),
                "ratio_variance_epsilon": RATIO_VARIANCE_EPS,
                "calmar_task": return_adjoint_contract("trajectory_calmar"),
                "backward": "canonical_block_detached_physical_surrogate_vjp",
                "model_forward_passes": 5 if objective.endswith("_parameter") else 2,
                "replay_absolute_tolerance": REPLAY_ABSOLUTE_TOLERANCE,
                "update_cadence": "one_optimizer_step_after_all_verified_replays"}
    if objective not in TRAJECTORY_OBJECTIVES:
        raise ValueError("return-adjoint contract requires one single trajectory metric")
    contract = {
        "abi": RETURN_ADJOINT_ABI,
        "objective": objective,
        "scope": "valid_date_weighted_complete_independently_reset_accounts",
        "return": "compound_per_account",
        "ratio_returns": "daily_log_returns_ddof0_252_periods",
        "ratio_variance_epsilon": RATIO_VARIANCE_EPS,
        "drawdown": "positive_magnitude_initial_nav_included",
        "backward": "canonical_block_detached_physical_surrogate_vjp",
        "replay_absolute_tolerance": REPLAY_ABSOLUTE_TOLERANCE,
        "update_cadence": ("one_optimizer_step_after_complete_return_tape"
                           if objective == "trajectory_return" else "one_optimizer_step_after_verified_replay"),
        "engine": ("single_pass_account_compound_gradient_rescale_v1"
                   if objective == "trajectory_return" else "two_pass_no_grad_ledger_record_verified_vjp_v2"),
    }
    if objective == "trajectory_calmar":
        contract.update(
            abi="annual_calmar_return_adjoint_v1",
            calmar_numerator="expm1_252_times_mean_daily_net_log_return",
            calmar_denominator="maximum_drawdown_magnitude_clamped_minimum",
            calmar_drawdown_epsilon=CALMAR_DRAWDOWN_EPS,
        )
    return contract


def account_offsets(accounts_by_rank, rows: int) -> tuple[int, ...]:
    """Reconstruct reset boundaries, rejecting gaps/duplicate owned accounts."""
    accounts = sorted((account for rank in accounts_by_rank for account in rank),
                      key=lambda account: account[1])
    if (not accounts or accounts[0][1] != 0 or accounts[-1][2] != rows
            or any(a[2] != b[1] for a, b in zip(accounts, accounts[1:]))
            or any(a[1] >= a[2] for a in accounts)
            or len({a[0] for a in accounts}) != len(accounts)):
        raise ValueError("return objective accounts must cover every physical date exactly once")
    return (0, *(int(account[2]) for account in accounts))


def trajectory_metric_loss(
    log_returns: Tensor, objective: str, episode_offsets: Sequence[int] | None = None,
    *, benchmark: Tensor | None = None,
) -> Tensor:
    """Negative Sharpe/compound return/Sortino/Calmar, or positive MDD magnitude.

    Each complete account starts at NAV 1. Multiple independently reset
    accounts contribute in proportion to valid dates. Ratios use daily log
    returns, ddof=0 and 252 annualization. The fixed variance epsilon follows
    the existing ratio-training contract, including finite cash gradients.
    Reported financial metrics keep their existing unsmoothed definitions.
    Calmar uses annualized compound net return divided by positive MDD, with
    only a fixed denominator floor for zero or near-zero drawdown accounts.
    """
    if objective in MULTIOBJECTIVE_OBJECTIVES:
        # Surgery is a vector field, not the derivative of a scalar aggregate.
        # A declared pure-log validation criterion owns checkpoint selection.
        objective = "log_utility"
    if objective in FUTURES_MARKET_GROWTH_OBJECTIVES:
        if episode_offsets is not None and tuple(episode_offsets) != (0, log_returns.numel()):
            raise ValueError("market-independent growth must use a single chronological account")
        return tx_market_growth_loss(log_returns, benchmark, objective)
    if objective not in TRAJECTORY_OBJECTIVES | {"log_utility"}:
        raise ValueError(f"unsupported return-adjoint objective: {objective}")
    if log_returns.ndim != 1 or not log_returns.is_floating_point():
        raise ValueError("return objective requires a one-dimensional floating tensor")
    if not bool(torch.isfinite(log_returns).all()):
        raise FloatingPointError("non-finite physical return cannot become a zero sample")
    n = log_returns.numel()
    if n == 0:
        return log_returns.double().sum() * 0.
    offsets = tuple(episode_offsets) if episode_offsets is not None else (0, n)
    if (len(offsets) < 2 or offsets[0] != 0 or offsets[-1] != n
            or any(a >= b for a, b in zip(offsets, offsets[1:]))):
        raise ValueError("episode offsets must cover every return exactly once")
    r = log_returns.double()
    lengths = torch.tensor([b - a for a, b in zip(offsets, offsets[1:])],
                           device=r.device, dtype=torch.long)
    starts = torch.tensor(offsets[:-1], device=r.device, dtype=torch.long)
    columns = torch.arange(max(b - a for a, b in zip(offsets, offsets[1:])), device=r.device)
    valid = columns[None, :] < lengths[:, None]
    indices = (starts[:, None] + columns[None, :]).clamp_max(n - 1)
    values = r[indices].masked_fill(~valid, 0.)
    count = lengths.to(r.dtype)
    mean = values.sum(1) / count
    if objective == "log_utility":
        per_account = -252. * mean
    elif objective == "trajectory_return":
        # Capital is reset between accounts, so do not compound across them.
        per_account = -torch.expm1(values.sum(1))
    elif objective == "trajectory_sharpe":
        variance = ((values - mean[:, None]).masked_fill(~valid, 0.)).square().sum(1) / count
        per_account = -(252. ** .5) * mean / (variance + RATIO_VARIANCE_EPS).sqrt()
    elif objective == "trajectory_sortino":
        downside = values.clamp_max(0.).square().sum(1) / count
        per_account = -(252. ** .5) * mean / (downside + RATIO_VARIANCE_EPS).sqrt()
    else:
        cumulative = values.cumsum(1)
        with_initial = torch.cat((values.new_zeros((len(offsets) - 1, 1)), cumulative), 1)
        peaks = with_initial.cummax(1).values[:, 1:]
        depth = -torch.expm1((cumulative - peaks).clamp_max(0.))
        per_account = depth.masked_fill(~valid, 0.).amax(1)
        if objective == "trajectory_calmar":
            annualized_return = torch.expm1(252. * mean)
            per_account = -annualized_return / per_account.clamp_min(CALMAR_DRAWDOWN_EPS)
    return (per_account * count).sum() / n


def observed_training_tx_factor(daily, train_rows, evaluation_rows, device) -> Tensor:
    """Bind each scored split to observed rolling TX labels; return only the training rows."""
    labels = np.asarray(daily.benchmark_log_returns)
    observed = np.asarray(daily.benchmark_observed_returns_mask)
    if labels.ndim != 1 or observed.dtype != np.bool_ or labels.shape != observed.shape:
        raise ValueError("missing observed daily TX benchmark provenance")
    for rows in (train_rows, *evaluation_rows):
        ids = np.asarray(rows)
        if (ids.ndim != 1 or ids.dtype.kind not in "iu" or not len(ids)
                or ids[0] < 0 or ids[-1] >= len(labels) or np.any(ids[1:] <= ids[:-1])
                or not observed[ids].all() or not np.isfinite(labels[ids]).all()):
            raise ValueError("scored decisions must have distinct chronological observed TX labels")
    return torch.as_tensor(labels[train_rows], dtype=torch.float64, device=device)


def tx_market_growth_loss(log_returns: Tensor, benchmark: Tensor | None, objective: str) -> Tensor:
    """Annual net log growth with a two-sided market correlation cost and optional downside windows."""
    if (benchmark is None or log_returns.ndim != 1 or benchmark.shape != log_returns.shape
            or not log_returns.is_floating_point() or not benchmark.is_floating_point()
            or objective not in FUTURES_MARKET_GROWTH_OBJECTIVES):
        raise ValueError("market growth requires aligned floating strategy and TX log returns")
    r = log_returns.double()
    if r.numel() == 0:
        return r.sum()
    m = benchmark.detach().to(r).expm1()
    s = r.expm1()
    if not bool(torch.isfinite(s).all() & torch.isfinite(m).all()):
        raise FloatingPointError("missing or non-finite market growth observation")
    sr, mr = s - s.mean(), m - m.mean()
    covariance = (sr * mr).mean()
    scale = sr.square().mean().clamp_min(RATIO_VARIANCE_EPS) * mr.square().mean().clamp_min(RATIO_VARIANCE_EPS)
    growth = r.mean()
    if objective == "trajectory_tx_regime_growth":
        # TX direction is a realized training/evaluation label. The policy never observes it.
        up, down = m > 0, m < 0
        nup, ndown = up.sum(), down.sum()
        up_growth = (r * up).sum() / nup.clamp_min(1)
        down_growth = (r * down).sum() / ndown.clamp_min(1)
        weaker = torch.where((nup > 0) & (ndown > 0), torch.minimum(up_growth, down_growth), growth)
        growth = torch.lerp(growth, weaker, TX_WORST_REGIME_WEIGHT)
    loss = -252. * growth + TX_CORRELATION_WEIGHT * covariance.square() / scale
    if objective == "trajectory_tx_downside_shortfall":
        stress = m.clamp_max(0.).square()
        total_stress = stress.sum()
        stress_weights = stress / torch.where(total_stress > 0, total_stress, 1.)
        shortfall = (stress_weights * (-r).clamp_min(0.)).sum()
        path = torch.cat((r.new_zeros(1), r.cumsum(0)))
        drawdown = (path.cummax(0).values - path).amax()
        loss = loss + (252. * TX_STRESS_SHORTFALL_WEIGHT) * shortfall + TX_MAX_LOG_DRAWDOWN_WEIGHT * drawdown
    if objective in {"trajectory_tx_multihorizon_growth", "trajectory_tx_regime_growth"}:
        prefix = torch.cat((r.new_zeros(1), r.cumsum(0)))
        horizons = [h for h in TX_DOWNSIDE_HORIZONS if h <= r.numel()]
        if horizons:
            downside = [(prefix[:-h] - prefix[h:]).clamp_min(0.).mean() * (252. / h) for h in horizons]
            loss = loss + TX_DOWNSIDE_WEIGHT * torch.stack(downside).mean()
    return loss


def return_adjoint_weights(
    log_returns: Tensor, objective: str, episode_offsets: Sequence[int], *, benchmark: Tensor | None = None,
) -> tuple[Tensor, Tensor]:
    """Factor dL/dtheta into whole-account dL/dr and the canonical ledger VJP.

    Existing trajectory reduction is -252/N * sum(weight_i * r_i).
    Therefore weight_i = -N/252 * dL/dr_i. The DDP loop already compensates
    its gradient mean by world_size for independent account ownership.
    """
    if objective in MULTIOBJECTIVE_OBJECTIVES:
        raise ValueError("multiobjective surgery requires all four task return gradients")
    with torch.enable_grad():
        leaf = log_returns.detach().double().clone().requires_grad_(True)
        value = trajectory_metric_loss(leaf, objective, episode_offsets, benchmark=benchmark)
        gradient, = torch.autograd.grad(value, leaf)
    if not bool(torch.isfinite(value) & torch.isfinite(gradient).all()):
        raise FloatingPointError("non-finite whole-account metric or return adjoint")
    return value.detach(), gradient.detach() * (-leaf.numel() / 252.)


def task_return_gradients(log_returns: Tensor, episode_offsets: Sequence[int]) -> tuple[Tensor, Tensor]:
    """Four raw dL/dr rows at one fixed policy, including annual log utility.

    The second objective is LOG return, independently of the compound-return
    single-loss experiment. No model/ledger graph is retained here.
    """
    if (log_returns.ndim == 1 and log_returns.is_floating_point() and log_returns.numel()
            and tuple(episode_offsets) == (0, log_returns.numel())):
        # One continuous account is the usual dated futures case. All four
        # objectives see the same FP64 observations and population moments.
        with torch.enable_grad():
            leaf = log_returns.detach().double().requires_grad_(True)
            mean = leaf.mean()
            annual = mean * 252.
            curve = leaf.cumsum(0)
            peaks = torch.cat((leaf.new_zeros(1), curve)).cummax(0).values[1:]
            depth = (-torch.expm1((curve - peaks).clamp_max(0.))).amax()
            calmar = -annual.expm1() / depth.clamp_min(CALMAR_DRAWDOWN_EPS)
            # Autograd preserves the original peak and tied-drawdown subgradient.
            calmar_grad, = torch.autograd.grad(calmar, leaf)
        with torch.no_grad():
            centered = leaf - mean
            downside = leaf.clamp_max(0.)
            vol = (centered.square().mean() + RATIO_VARIANCE_EPS).sqrt()
            down_vol = (downside.square().mean() + RATIO_VARIANCE_EPS).sqrt()
            annual_scale = -(252. ** .5)
            values = torch.stack((annual_scale * mean / vol, -annual,
                                  annual_scale * mean / down_vol, calmar))
            n = leaf.numel()
            gradients = torch.stack((
                (annual_scale / (n * vol)) * (1. - mean * (centered - centered.mean()) / vol.square()),
                torch.full_like(leaf, -252. / n),
                (annual_scale / (n * down_vol)) * (1. - mean * downside / down_vol.square()),
                calmar_grad,
            ))
        if not bool(torch.isfinite(values).all() & torch.isfinite(gradients).all()):
            raise FloatingPointError("non-finite multiobjective return adjoints")
        return values, gradients
    values, gradients = [], []
    with torch.enable_grad():
        leaf = log_returns.detach().double().clone().requires_grad_(True)
        for objective in TASK_OBJECTIVES:
            value = trajectory_metric_loss(leaf, objective, episode_offsets)
            gradient, = torch.autograd.grad(value, leaf)
            values.append(value.detach())
            gradients.append(gradient.detach())
    values, gradients = torch.stack(values), torch.stack(gradients)
    if not bool(torch.isfinite(values).all() & torch.isfinite(gradients).all()):
        raise FloatingPointError("non-finite multiobjective return adjoints")
    return values, gradients


class CompoundReturnAdjoint:
    """Accumulate -exp(sum(r)) d(sum(r)) once per independent account.

    The physical trainer already accumulates -252/N * sum(r) gradients,
    including DDP's world-size compensation. At each account boundary multiply
    by N_account/252 * exp(sum(r)), then add to the epoch gradient. No model
    forward/ledger replay or retained activation graph is needed. Unused
    parameters stay absent so weight decay cannot silently activate them.
    """

    def __init__(self, parameters):
        self.parameters = tuple(p for p in parameters if p.requires_grad)
        self.total = {}

    @torch.no_grad()
    def finish_account(self, log_return_sum: Tensor, rows: int):
        if rows <= 0 or log_return_sum.numel() != 1:
            raise ValueError("compound adjoint needs one complete account")
        scale = log_return_sum.double().exp() * (rows / 252.)
        from stockagent.backtest.tw_day_trade_graph import ledger_predicate
        if not ledger_predicate(torch.isfinite(scale), 'compound_return_gradient_scale'):
            raise FloatingPointError("compound account return adjoint is non-finite")
        active = [p for p in self.parameters if p.grad is not None]
        grads = [p.grad for p in active]
        if grads:
            torch._foreach_mul_(grads, scale)
        existing = [p for p in active if id(p) in self.total]
        if existing:
            torch._foreach_add_([self.total[id(p)] for p in existing], [p.grad for p in existing])
        for p in active:
            if id(p) not in self.total:
                self.total[id(p)] = p.grad
            p.grad = None

    @torch.no_grad()
    def restore_epoch_gradients(self):
        for p in self.parameters:
            if p.grad is not None:
                raise RuntimeError("unfinished account gradients cannot enter the epoch update")
            p.grad = self.total.get(id(p))


@dataclass
class ReturnAdjointTape:
    """Date-indexed return collection; no retained NN/ledger activation graph."""

    values: Tensor
    counts: Tensor
    expected: Tensor | None = None
    maximum_replay_error: float = 0.
    actions: Tensor | None = None
    expected_actions: Tensor | None = None
    action_errors: Tensor | None = None
    replay_recorded_market: bool = False

    @classmethod
    def create(cls, rows: int, device: torch.device, *, expected: Tensor | None = None,
               expected_actions: Tensor | None = None, replay_recorded_market: bool = False):
        if rows <= 0:
            raise ValueError("return tape needs valid training dates")
        if replay_recorded_market and (expected_actions is None or expected is None
                or expected_actions.ndim != 3 or expected_actions.shape[-1] != 2 or expected_actions.shape[0] != rows):
            raise ValueError("fixed market replay requires the recorded chronological packet and daily returns")
        return cls(torch.zeros(rows, dtype=torch.float64, device=device),
                   torch.zeros(rows, dtype=torch.int32, device=device), expected,
                   expected_actions=expected_actions, replay_recorded_market=replay_recorded_market)

    @torch.no_grad()
    def reset_recording(self):
        """Discard a failed speculative pass while preserving its replay oracle."""
        self.values.zero_()
        self.counts.zero_()
        self.actions = None
        self.action_errors = None
        self.maximum_replay_error = 0.

    @torch.no_grad()
    def record_actions(self, start: int, actions: Tensor):
        stop = start + actions.shape[0]
        if actions.ndim not in (2, 3) or start < 0 or stop > self.values.numel():
            raise ValueError("return tape actions do not align with physical dates")
        if self.expected_actions is not None:
            reference = self.expected_actions[start:stop]
            if reference.shape != actions.shape or reference.dtype != actions.dtype:
                raise ValueError("policy replay packet shape or precision changed")
            if self.action_errors is None:
                self.action_errors = self.values.new_zeros(self.values.numel())
            delta = (actions.detach() - reference).abs().flatten(1).amax(1)
            self.action_errors[start:stop].copy_(delta)
            return
        if self.actions is None:
            self.actions = actions.new_zeros((self.values.numel(), *actions.shape[1:]))
        self.actions[start:stop].copy_(actions.detach())

    def market_packet_for_replay(self, start: int, packet: Tensor) -> Tensor:
        """Reuse the recorded primal while differentiating the recomputed policy."""
        if not self.replay_recorded_market:
            return packet
        count = min(packet.shape[0], self.values.numel() - start)
        reference = self.expected_actions[start:start + count]
        current = packet[:count]
        if reference.shape != current.shape or reference.dtype != current.dtype:
            raise ValueError("recorded market packet axes changed")
        fixed = reference + (current - current.detach())
        return fixed if count == len(packet) else torch.cat((fixed, packet[count:]), dim=0)

    @torch.no_grad()
    def record(self, start: int, returns: Tensor, sample_mask: Tensor):
        stop = min(self.values.numel(), start + returns.numel())
        count = stop - start
        if (start < 0 or returns.ndim != 1 or count <= 0
                or sample_mask.ndim != 1 or sample_mask.numel() != returns.numel()):
            raise ValueError("unaligned or out-of-scope return tape rows")
        mask = sample_mask[:count].bool()
        self.values[start:stop].add_(returns[:count].detach().double().masked_fill(~mask, 0.))
        self.counts[start:stop].add_(mask.to(torch.int32))

    @torch.no_grad()
    def finish(self, *, replicated: bool = False):
        complete = (self.counts == 1).all() & torch.isfinite(self.values).all()
        if dist.is_available() and dist.is_initialized():
            if replicated:
                reference = self.values.clone()
                dist.broadcast(reference, src=0)
                complete = (complete & (self.values == reference).all()).to(torch.int32)
                dist.all_reduce(complete, op=dist.ReduceOp.MIN)
            else:
                dist.all_reduce(self.values, op=dist.ReduceOp.SUM)
                dist.all_reduce(self.counts, op=dist.ReduceOp.SUM)
                complete = (self.counts == 1).all() & torch.isfinite(self.values).all()
        if not bool(complete):
            raise RuntimeError("return tape has missing, duplicated or non-finite dates")
        if self.replay_recorded_market:
            if self.action_errors is None:
                raise RuntimeError("missing recomputed market packet error")
            # Compact packets use a binary visibility field. Changing a bit
            # exceeds the request tolerance by six orders of magnitude.
            maximum = self.action_errors.amax()
            if dist.is_available() and dist.is_initialized():
                dist.all_reduce(maximum, op=dist.ReduceOp.MAX)
            if not bool(torch.isfinite(maximum) & (maximum <= MARKET_REQUEST_REPLAY_TOLERANCE)):
                raise RuntimeError(f"fixed market policy changed before optimizer step: {float(maximum):.9g}")
        if self.expected is not None:
            if self.expected.shape != self.values.shape:
                raise ValueError("replay return tape shape changed")
            error = (self.values - self.expected).abs().amax()
            self.maximum_replay_error = float(error)
            if self.maximum_replay_error > REPLAY_ABSOLUTE_TOLERANCE:
                row = int((self.values - self.expected).abs().argmax())
                detail = "policy_action_max_abs_error=unavailable"
                errors = self.values.new_tensor([1., 0., 0.]) if self.action_errors is None else torch.stack(
                    (self.values.new_zeros(()), self.action_errors.amax(), self.action_errors[row]))
                # Sharded annual accounts may already have raised locally in
                # the ledger. Only replicated tapes share this failure phase.
                if replicated and dist.is_available() and dist.is_initialized():
                    dist.all_reduce(errors, op=dist.ReduceOp.MAX)
                if not bool(errors[0]):
                    detail = (f"policy_action_max_abs_error={float(errors[1]):.9g}; "
                              f"policy_action_error_at_return_row={float(errors[2]):.9g}")
                raise RuntimeError(f"fixed-policy return replay changed before optimizer step: {float(error):.3g}; "
                                   f"date_row={row}; {detail}")
        return self.values
