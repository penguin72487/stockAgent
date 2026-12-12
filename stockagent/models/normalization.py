from __future__ import annotations

import math
import os

import torch
import torch.nn.functional as F

from stockagent.portfolio_contract import (
    DEFAULT_PORTFOLIO_ACTIVATION,
    normalize_portfolio_activation,
)
from stockagent.profiling import profile_range

PORTFOLIO_L1_EPS = 1.0e-8


def apply_portfolio_activation(logits: torch.Tensor, activation: str | None = None) -> torch.Tensor:
    with profile_range("portfolio.activation"):
        activation_name = normalize_portfolio_activation(activation)
        if activation_name in {"identity", "pre_normalized"}:
            return torch.nan_to_num(logits, nan=0.0)
        logits = torch.nan_to_num(logits, nan=0.0)
        if activation_name == "tanh":
            return torch.tanh(logits)
        if activation_name == "softsign":
            return logits / (1.0 + logits.abs())
        if activation_name == "isru":
            return logits * torch.rsqrt(1.0 + logits.square())
        if activation_name == "erf":
            return torch.erf(logits * (math.sqrt(math.pi) / 2.0))
        if activation_name == "atan":
            return (2.0 / math.pi) * torch.atan(logits * (math.pi / 2.0))
        if activation_name == "gudermannian":
            return (2.0 / math.pi) * torch.atan(torch.sinh(logits * (math.pi / 2.0)))
    raise AssertionError(f"Unhandled portfolio activation: {activation_name}")


def finite_mask_fill_value(values: torch.Tensor) -> float:
    if not values.dtype.is_floating_point:
        return -1e9
    return float(torch.finfo(values.dtype).min)


def masked_cross_sectional_mean_finite(
    values: torch.Tensor,
    mask: torch.Tensor | None,
) -> torch.Tensor:
    """Masked cross-sectional mean for callers that already guarantee finite values."""
    if mask is None:
        return values.mean(dim=1, keepdim=True)

    mask_f = mask.to(dtype=values.dtype)
    denom = mask_f.sum(dim=1, keepdim=True).clamp_min(1.0)
    return (values * mask_f).sum(dim=1, keepdim=True) / denom


def masked_cross_sectional_mean(values: torch.Tensor, mask: torch.Tensor | None) -> torch.Tensor:
    values = torch.nan_to_num(values, nan=0.0, posinf=0.0, neginf=0.0)
    return masked_cross_sectional_mean_finite(values, mask)


def masked_softmax(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    activation: str | None = None,
) -> torch.Tensor:
    return masked_activation_l1_weights(logits, mask, long_only=True, activation=activation)


def masked_activation_l1_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    long_only: bool = False,
    activation: str | None = None,
    eps: float = PORTFOLIO_L1_EPS,
) -> torch.Tensor:
    """Convert scores to portfolio weights via optional activation + L1 normalization.

    With the default identity activation, raw scores are normalized directly.
    Other activations can be selected as post-processing transforms.  The L1
    denominator controls gross exposure and keeps the row sum of absolute
    weights at 1 for non-empty active rows.  For long-only callers, negative
    activated outputs are clipped out.
    """
    with profile_range("portfolio.activation_l1"):
        weights = apply_portfolio_activation(logits, activation)
        if long_only:
            weights = weights.clamp_min(0.0)
        if mask is None:
            with profile_range("portfolio.normalize_l1"):
                denom = weights.abs().sum(dim=1, keepdim=True)
                return torch.where(denom > 0.0, weights / denom.clamp_min(float(eps)), torch.zeros_like(weights))

        mask_bool = mask.bool()
        with profile_range("portfolio.mask_where"):
            weights = torch.where(mask_bool, weights, torch.zeros_like(weights))
        with profile_range("portfolio.normalize_l1"):
            denom = weights.abs().sum(dim=1, keepdim=True)
            return torch.where(denom > 0.0, weights / denom.clamp_min(float(eps)), torch.zeros_like(weights))


def masked_cash_asset_l1_weights(
    stock_logits: torch.Tensor,
    cash_logit: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    long_only: bool = False,
    activation: str | None = "identity",
    eps: float = PORTFOLIO_L1_EPS,
) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
    """Jointly allocate one explicit cash action and signed stock actions.

    The cash action is a model score, not residual buying power.  Its positive
    score competes in the same L1 denominator as every stock score, so every
    row satisfies ``sum(abs(stock_weights)) + cash_weight == 1`` (up to
    floating-point rounding).  Cash cannot be short, hence the smooth
    ``softplus`` mapping from its unconstrained model logit.
    """

    if stock_logits.ndim != 2:
        raise ValueError("cash-L1 stock logits must have shape [B,S]")
    if cash_logit.ndim == 1:
        cash_logit = cash_logit.unsqueeze(1)
    if tuple(cash_logit.shape) != (int(stock_logits.size(0)), 1):
        raise ValueError("cash-L1 cash logit must have shape [B] or [B,1]")

    stock_scores = apply_portfolio_activation(stock_logits, activation).float()
    if long_only:
        stock_scores = stock_scores.clamp_min(0.0)
    if mask is not None:
        mask_bool = mask.to(device=stock_logits.device, dtype=torch.bool)
        if tuple(mask_bool.shape) != tuple(stock_logits.shape):
            raise ValueError("cash-L1 mask must match stock logits")
        stock_scores = stock_scores.masked_fill(~mask_bool, 0.0)

    clean_cash_logit = torch.nan_to_num(
        cash_logit.float(), nan=0.0, posinf=0.0, neginf=0.0
    )
    positive_cash_score = F.softplus(clean_cash_logit)
    denominator = stock_scores.abs().sum(dim=1, keepdim=True) + positive_cash_score
    denominator = denominator.clamp_min(float(eps))
    stock_weights = stock_scores / denominator
    cash_weight = positive_cash_score / denominator
    return stock_weights, cash_weight.squeeze(1), positive_cash_score.squeeze(1)


def masked_learned_cash_weights(
    stock_logits: torch.Tensor,
    cash_logit: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    long_only: bool = False,
    activation: str | None = "identity",
    eps: float = PORTFOLIO_L1_EPS,
) -> tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
    """Allocate signed direction behind an independent learned cash gate.

    The signed stock logits determine only relative portfolio direction.  One
    contextual cash logit independently selects cash in ``[0,1]``; its
    complement scales the unit-L1 stock direction.  Separating these two
    degrees of freedom prevents either candidate count or arbitrary score
    magnitude from forcing full investment.  Replicating an otherwise
    identical candidate set splits its directional weights but leaves total
    risky gross and cash unchanged.

    If every active stock score is exactly zero, the requested portfolio is
    exactly flat cash regardless of the gate.  Execution masks, lot rounding
    and volume capacity are deliberately downstream and never manufacture the
    model's cash allocation.

    This is a distinct checkpoint/output contract from historical ``cash_l1``
    and ``projection_l1``.  The legacy functions remain available only so old
    artifacts can be replayed exactly.
    """

    if stock_logits.ndim != 2:
        raise ValueError("learned-cash stock logits must have shape [B,S]")
    if cash_logit.ndim == 1:
        cash_logit = cash_logit.unsqueeze(1)
    if tuple(cash_logit.shape) != (int(stock_logits.size(0)), 1):
        raise ValueError("learned-cash cash logit must have shape [B] or [B,1]")

    if mask is None:
        mask_bool = torch.ones_like(stock_logits, dtype=torch.bool)
    else:
        mask_bool = mask.to(device=stock_logits.device, dtype=torch.bool)
        if tuple(mask_bool.shape) != tuple(stock_logits.shape):
            raise ValueError("learned-cash mask must match stock logits")

    stock_scores = apply_portfolio_activation(stock_logits, activation).float()
    if long_only:
        stock_scores = stock_scores.clamp_min(0.0)
    stock_scores = stock_scores.masked_fill(~mask_bool, 0.0)
    clean_cash_logit = torch.nan_to_num(
        cash_logit.float(), nan=0.0, posinf=0.0, neginf=0.0
    )
    cash_gate = torch.sigmoid(clean_cash_logit)
    directional_gross = stock_scores.abs().sum(dim=1, keepdim=True)
    unit_direction = torch.where(
        directional_gross > float(eps),
        stock_scores / directional_gross.clamp_min(float(eps)),
        torch.zeros_like(stock_scores),
    )
    requested_risky_gross = 1.0 - cash_gate
    stock_weights = unit_direction * requested_risky_gross
    # The exact zero-score state owns no risky position. Derive final cash from
    # the actual stock vector so the accounting identity remains exact there.
    actual_risky_gross = stock_weights.abs().sum(dim=1, keepdim=True)
    cash_weight = (1.0 - actual_risky_gross).clamp(0.0, 1.0)
    return (
        stock_weights,
        cash_weight.squeeze(1),
        requested_risky_gross.squeeze(1),
    )


def masked_decoupled_entmax_cash_weights(
    selection_logits: torch.Tensor,
    direction_logits: torch.Tensor,
    cash_logit: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    long_only: bool = False,
    normalize_direction: bool = False,
) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Independently learn stock selection, signed conviction and cash.

    Selection is entmax-1.5 of cross-sectionally standardized rank scores.
    Direction is tanh of a separate score (sigmoid for long-only). A contextual
    cash gate supplies the maximum risky budget. The original mode lets
    uncertain direction leave additional cash. The v2 mode normalizes the
    signed selection before applying that gate, so only the cash head sets
    gross exposure. An exactly empty direction still stays in cash. These are
    distinct output ABIs, not changes to execution, fees or integer accounting.
    """
    if selection_logits.ndim != 2 or direction_logits.shape != selection_logits.shape:
        raise ValueError("decoupled selection and direction must have matching [B,S] shapes")
    if cash_logit.ndim == 1:
        cash_logit = cash_logit.unsqueeze(1)
    if cash_logit.shape != (selection_logits.size(0), 1):
        raise ValueError("decoupled cash logit must have shape [B] or [B,1]")
    mask_bool = (torch.ones_like(selection_logits, dtype=torch.bool) if mask is None
                 else mask.to(device=selection_logits.device, dtype=torch.bool))
    if mask_bool.shape != selection_logits.shape:
        raise ValueError("decoupled mask must match selection logits")
    selection = torch.nan_to_num(selection_logits.float(), nan=0.0, posinf=0.0, neginf=0.0)
    selection = selection.masked_fill(~mask_bool, 0.0)
    count = mask_bool.sum(dim=1, keepdim=True).clamp_min(1).float()
    # Max scaling avoids overflow in the variance. Clamp before sqrt so the
    # constant-score and all-masked states have finite backward derivatives.
    scaled = selection / selection.abs().amax(dim=1, keepdim=True).clamp_min(1.0)
    centered = (scaled - scaled.sum(dim=1, keepdim=True) / count).masked_fill(~mask_bool, 0.0)
    rms = (centered.square().sum(dim=1, keepdim=True) / count).clamp_min(
        torch.finfo(torch.float32).eps ** 2).sqrt()
    relative = _masked_entmax15(centered / rms, mask_bool, implicit_backward=True).float()
    clean_direction = torch.nan_to_num(direction_logits.float(), nan=0.0, posinf=0.0, neginf=0.0)
    direction = (torch.sigmoid(clean_direction) if long_only else torch.tanh(clean_direction))
    direction = direction.masked_fill(~mask_bool, 0.0)
    clean_cash = torch.nan_to_num(cash_logit.float(), nan=0.0, posinf=0.0, neginf=0.0)
    budget = torch.sigmoid(-clean_cash)
    signed_selection = relative * direction
    if normalize_direction:
        magnitude = signed_selection.abs().sum(dim=1, keepdim=True)
        signed_selection = torch.where(
            magnitude > PORTFOLIO_L1_EPS,
            signed_selection / magnitude.clamp_min(PORTFOLIO_L1_EPS),
            torch.zeros_like(signed_selection),
        )
    weights = (signed_selection * budget).masked_fill(~mask_bool, 0.0)
    gross = weights.abs().sum(dim=1)
    cash = (1.0 - gross).clamp(0.0, 1.0)
    return weights, {
        "decoupled_relative_allocation": relative,
        "decoupled_direction": direction,
        "decoupled_direction_logits": direction_logits,
        "cash_weight": cash,
        "cash_gate_risky_gross": budget.squeeze(1),
        "risky_gross_weight": gross,
        "implicit_cash_weight": cash,
    }


def _masked_distribution(
    logits: torch.Tensor,
    mask: torch.Tensor,
    *,
    transform: str,
    eps: float = 1e-12,
) -> torch.Tensor:
    with profile_range(f"portfolio.distribution.{transform}"):
        transform_name = str(transform).strip().lower().replace("-", "_")
        if transform_name in {"softmax", "action_softmax"}:
            mask_fill = finite_mask_fill_value(logits)
            safe_logits = torch.nan_to_num(logits, nan=0.0)
            safe_logits = safe_logits.masked_fill(~mask, mask_fill)
            probs = torch.softmax(safe_logits.float(), dim=1).to(dtype=logits.dtype)
            return probs.masked_fill(~mask, 0.0)
        if transform_name in {"sparsemax", "action_sparsemax"}:
            return _masked_sparsemax(logits, mask, eps=eps)
        if transform_name in {"entmax", "entmax15", "entmax_15", "action_entmax", "action_entmax15"}:
            return _masked_entmax15(logits, mask, eps=eps)
    raise ValueError("signed action transform must be 'softmax', 'sparsemax', or 'entmax15'")


def _masked_sparsemax(
    logits: torch.Tensor,
    mask: torch.Tensor,
    *,
    eps: float = 1e-12,
) -> torch.Tensor:
    """Masked sparsemax over dim=1."""
    with profile_range("portfolio.sparsemax"):
        mask_bool = mask.bool()
        logits_f = torch.nan_to_num(logits.float(), nan=0.0)
        valid_count = mask_bool.sum(dim=1, keepdim=True)
        safe_logits = logits_f.masked_fill(~mask_bool, -1e9)
        sorted_logits = torch.sort(safe_logits, dim=1, descending=True).values
        cssv = sorted_logits.cumsum(dim=1)
        k = torch.arange(1, logits.size(1) + 1, device=logits.device, dtype=logits_f.dtype).view(1, -1)
        support = 1.0 + k * sorted_logits > cssv
        k_z = support.sum(dim=1, keepdim=True).clamp_min(1)
        tau = (cssv.gather(1, k_z.long() - 1) - 1.0) / k_z.to(dtype=logits_f.dtype)
        probs = (safe_logits - tau).clamp_min(0.0).masked_fill(~mask_bool, 0.0)
        denom = probs.sum(dim=1, keepdim=True)
        probs = torch.where(
            (valid_count > 0) & (denom > 0.0),
            probs / denom.clamp_min(float(eps)),
            torch.zeros_like(probs),
        )
        return probs.to(dtype=logits.dtype)


class _Entmax15Implicit(torch.autograd.Function):
    """Keep the legacy forward but differentiate the simplex constraint.

    Branches in threshold bisection do not supply the implicit derivative of
    its root. At alpha=1.5 the exact VJP is s*(v-<s,v>/sum(s)), s=sqrt(p).
    Saving only probabilities also removes all 32 search iterations from the
    backward tape. Higher-order differentiation is not part of this ABI.
    """

    @staticmethod
    def forward(ctx, logits, mask, eps, n_iter, saved_probabilities):
        ctx.fused_cuda = (
            os.environ.get("STOCKAGENT_FUTURES_FOLD14_FUSED_ENTMAX_TRIAL") == "1"
            and logits.is_cuda and logits.dtype == torch.float32 and logits.is_contiguous()
            and mask.dtype == torch.bool and mask.device == logits.device and mask.is_contiguous()
            and logits.ndim == 2 and logits.size(0) > 0 and 0 < logits.size(1) <= 4096
            and eps == 1e-12 and n_iter == 32 and not torch.compiler.is_compiling()
            and (saved_probabilities is None or saved_probabilities.is_contiguous())
        )
        if saved_probabilities is not None:
            probabilities = saved_probabilities
        elif ctx.fused_cuda:
            from stockagent.models.entmax_cuda import entmax15_forward

            probabilities = entmax15_forward(logits, mask)
        else:
            probabilities = _masked_entmax15(logits, mask, eps=eps, n_iter=n_iter)
        ctx.save_for_backward(probabilities)
        return probabilities

    @staticmethod
    def backward(ctx, grad_output):
        (probabilities,) = ctx.saved_tensors
        if ctx.fused_cuda:
            from stockagent.models.entmax_cuda import entmax15_vjp

            return entmax15_vjp(probabilities, grad_output), None, None, None, None
        root = probabilities.float().sqrt()
        grad = grad_output.float()
        correction = (root * grad).sum(dim=1, keepdim=True) / root.sum(
            dim=1, keepdim=True).clamp_min(torch.finfo(torch.float32).tiny)
        return (root * (grad - correction)).to(dtype=probabilities.dtype), None, None, None, None


def _masked_entmax15(
    logits: torch.Tensor,
    mask: torch.Tensor,
    *,
    eps: float = 1e-12,
    n_iter: int = 32,
    implicit_backward: bool = False,
    saved_probabilities: torch.Tensor | None = None,
) -> torch.Tensor:
    """Masked alpha=1.5 entmax over dim=1.

    For alpha=1.5, p_i = relu((z_i - tau) / 2)^2.  Bisection finds tau so
    each valid row sums to one.  The operation is differentiable almost
    everywhere, and exact zeros are the useful sparse case.
    """
    if implicit_backward or saved_probabilities is not None:
        return _Entmax15Implicit.apply(logits, mask, eps, n_iter, saved_probabilities)
    with profile_range("portfolio.entmax15"):
        mask_bool = mask.bool()
        logits_f = torch.nan_to_num(logits.float(), nan=0.0)
        valid_count = mask_bool.sum(dim=1, keepdim=True)
        safe_logits = logits_f.masked_fill(~mask_bool, -1e9)
        max_val = safe_logits.max(dim=1, keepdim=True).values
        tau_lo = max_val - 2.0 * valid_count.clamp_min(1).to(dtype=logits_f.dtype).sqrt()
        tau_hi = max_val
        for _ in range(int(n_iter)):
            tau_mid = (tau_lo + tau_hi) * 0.5
            probs_mid = ((logits_f - tau_mid).clamp_min(0.0) * 0.5).square().masked_fill(~mask_bool, 0.0)
            too_large = probs_mid.sum(dim=1, keepdim=True) > 1.0
            tau_lo = torch.where(too_large, tau_mid, tau_lo)
            tau_hi = torch.where(too_large, tau_hi, tau_mid)

        tau = (tau_lo + tau_hi) * 0.5
        probs = ((logits_f - tau).clamp_min(0.0) * 0.5).square().masked_fill(~mask_bool, 0.0)
        denom = probs.sum(dim=1, keepdim=True)
        probs = torch.where(
            (valid_count > 0) & (denom > 0.0),
            probs / denom.clamp_min(float(eps)),
            torch.zeros_like(probs),
        )
        return probs.to(dtype=logits.dtype)


def masked_signed_action_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    transform: str = "softmax",
    long_only: bool = False,
    short_mask: torch.Tensor | None = None,
    cash_logit: float = 0.0,
    return_parts: bool = False,
) -> torch.Tensor | tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Allocate over long/short/cash actions and return net portfolio weights.

    Long/short mode creates a single action distribution over ``[long_i]``,
    ``[short_i]``, and one cash action.  Net holding is ``long_i - short_i``.
    ``short_mask`` may further restrict which otherwise tradable instruments
    have a short action; this supports mixed universes such as signed futures
    plus long-only options without inventing an executable short-option leg.
    This keeps the permitted long/short ratio free and leaves unused gross
    exposure as implicit cash.  ``sparsemax`` and ``entmax15`` use the same
    action set but can produce exact zero actions.
    """
    with profile_range("portfolio.action_head"):
        if mask is None:
            mask_bool = torch.ones_like(logits, dtype=torch.bool)
        else:
            mask_bool = mask.to(device=logits.device, dtype=torch.bool)
        if short_mask is None:
            short_mask_bool = mask_bool
        else:
            short_mask_bool = short_mask.to(
                device=logits.device, dtype=torch.bool
            )
            if tuple(short_mask_bool.shape) != tuple(logits.shape):
                raise ValueError("short_mask must match logits")
            short_mask_bool = short_mask_bool & mask_bool
        clean_logits = torch.nan_to_num(logits, nan=0.0)
        with profile_range("portfolio.action_mask_where"):
            clean_logits = clean_logits.masked_fill(~mask_bool, 0.0)
        cash = torch.full(
            (clean_logits.size(0), 1),
            float(cash_logit),
            device=clean_logits.device,
            dtype=clean_logits.dtype,
        )
        cash_mask = torch.ones((clean_logits.size(0), 1), device=clean_logits.device, dtype=torch.bool)

        with profile_range("portfolio.action_allocation"):
            if long_only:
                action_logits = torch.cat([clean_logits, cash], dim=1)
                action_mask = torch.cat([mask_bool, cash_mask], dim=1)
                probs = _masked_distribution(action_logits, action_mask, transform=transform)
                long_alloc = probs[:, : clean_logits.size(1)].masked_fill(~mask_bool, 0.0)
                short_alloc = torch.zeros_like(long_alloc)
                cash_alloc = probs[:, clean_logits.size(1)]
                weights = long_alloc
            else:
                action_logits = torch.cat([clean_logits, -clean_logits, cash], dim=1)
                action_mask = torch.cat(
                    [mask_bool, short_mask_bool, cash_mask], dim=1
                )
                probs = _masked_distribution(action_logits, action_mask, transform=transform)
                width = clean_logits.size(1)
                long_alloc = probs[:, :width].masked_fill(~mask_bool, 0.0)
                short_alloc = probs[:, width : 2 * width].masked_fill(
                    ~short_mask_bool, 0.0
                )
                cash_alloc = probs[:, 2 * width]
                weights = long_alloc - short_alloc

        with profile_range("portfolio.action_final_mask"):
            weights = weights.masked_fill(~mask_bool, 0.0)
        if not return_parts:
            return weights
        implicit_cash = (1.0 - weights.abs().sum(dim=1)).clamp_min(0.0)
        parts = {
            "action_long_alloc": long_alloc,
            "action_short_alloc": short_alloc,
            "action_cash_alloc": cash_alloc,
            # In signed action modes, uninvested net gross also includes
            # simultaneous long/short actions that cancel within one stock.
            # Keep the historical implicit-cash field and expose that portion
            # separately so it cannot be mistaken for chosen cash allocation.
            "action_cancellation_cash": (implicit_cash - cash_alloc).clamp_min(0.0),
            "implicit_cash_weight": implicit_cash,
        }
        return weights, parts


def masked_cash_entmax15_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    short_mask: torch.Tensor | None = None,
    long_mask: torch.Tensor | None = None,
    radius: float = 1.0,
    eps: float = PORTFOLIO_L1_EPS,
    return_parts: bool = False,
    preserve_fp32_output: bool = False,
    preserve_zero_score_gradient: bool = False,
) -> torch.Tensor | tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Sparse signed allocation with dimension-invariant residual cash.

    Entmax-1.5 chooses relative legs from legal directional evidence. Each
    selected leg keeps its own parameter-free conviction
    ``score / (1 + abs(score))``; unused gross remains cash. Therefore zero
    evidence is all cash, one strong sparse leg is not averaged over thousands
    of weak candidates, and gross stays below ``radius`` without normalizing
    every nonzero row to the boundary.
    """

    if logits.ndim != 2:
        raise ValueError("cash-entmax logits must have shape [B,S]")
    radius_value = float(radius)
    if not math.isfinite(radius_value) or not 0.0 < radius_value <= 1.0:
        raise ValueError("cash-entmax radius must be in (0,1]")
    mask_bool = (
        torch.ones_like(logits, dtype=torch.bool)
        if mask is None
        else mask.to(device=logits.device, dtype=torch.bool)
    )
    if tuple(mask_bool.shape) != tuple(logits.shape):
        raise ValueError("cash-entmax mask must match logits")
    if short_mask is None:
        short_mask_bool = mask_bool
    else:
        short_mask_bool = short_mask.to(device=logits.device, dtype=torch.bool)
        if tuple(short_mask_bool.shape) != tuple(logits.shape):
            raise ValueError("short_mask must match logits")
        short_mask_bool = short_mask_bool & mask_bool

    clean = torch.nan_to_num(logits.float(), nan=0.0, posinf=0.0, neginf=0.0)
    legal_evidence = torch.where(
        short_mask_bool,
        clean.abs(),
        clean.clamp_min(0.0),
    ).masked_fill(~mask_bool, 0.0)
    direction = torch.where(
        short_mask_bool,
        clean.sign(),
        torch.ones_like(clean),
    )
    if long_mask is not None:
        long_mask_bool = long_mask.to(device=logits.device, dtype=torch.bool)
        if tuple(long_mask_bool.shape) != tuple(logits.shape):
            raise ValueError("long_mask must match logits")
        long_mask_bool = long_mask_bool & mask_bool
        # Restrict directions before selection; positive scores never become
        # short conviction. Omitted long_mask retains the historical graph.
        legal_evidence = torch.where(
            long_mask_bool, legal_evidence,
            torch.where(short_mask_bool, (-clean).clamp_min(0.0), 0.0),
        )
        direction = torch.where(long_mask_bool, direction, -torch.ones_like(clean))
        mask_bool = mask_bool & (long_mask_bool | short_mask_bool)
    relative = _masked_entmax15(legal_evidence, mask_bool, eps=eps).float()
    conviction = legal_evidence / (1.0 + legal_evidence)
    if preserve_zero_score_gradient:
        # Algebraically identical to direction * conviction, but the direct
        # signed expression has derivative 1 at zero. The historical expression
        # has zero derivative there because sign(0) * abs(0) hides both paths.
        legal_scores = torch.where(
            short_mask_bool, clean, clean.clamp_min(0.0)
        ).masked_fill(~mask_bool, 0.0)
        if long_mask is not None:
            legal_scores = torch.where(long_mask_bool, legal_scores, clean.clamp_max(0.0))
            legal_scores = legal_scores.masked_fill(~mask_bool, 0.0)
        weights = relative * (legal_scores / (1.0 + legal_evidence)) * radius_value
    else:
        weights = relative * direction * conviction * radius_value
    weights = weights.masked_fill(~mask_bool, 0.0)
    # The historical cash_entmax15 contract returns the input dtype.  Exact
    # whole-lot ledgers need the new score_entmax_cash contract to retain the
    # FP32 allocation computed above under BF16 autocast; casting it back can
    # move a target across a 1,000-share boundary.  Keep the old default for
    # checkpoint/artifact replay compatibility.
    if not preserve_fp32_output:
        weights = weights.to(dtype=logits.dtype)
    if not return_parts:
        return weights
    gross = weights.float().abs().sum(dim=1)
    return weights, {
        "cash_entmax_relative_alloc": relative.to(dtype=logits.dtype),
        "cash_entmax_conviction": conviction.to(dtype=logits.dtype),
        "cash_entmax_risk_fraction": (gross / radius_value).clamp(0.0, 1.0),
        "cash_entmax_cash_fraction": (1.0 - gross).clamp_min(0.0),
        "implicit_cash_weight": (1.0 - gross).clamp_min(0.0),
    }


def masked_score_entmax_global_cash_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    short_mask: torch.Tensor | None = None,
    return_parts: bool = False,
) -> torch.Tensor | tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Learn one sparse signed portfolio and a shared cash budget from stock scores.

    Entmax-1.5 allocates relative evidence over legal stocks. Its weighted mean
    score magnitude ``q`` sets risky gross to ``q / (1 + q)``. Computing final
    weights as ``p_i * legal_score_i / (1 + q)`` is essential: it preserves a
    nonzero stock-score gradient at the exact all-cash, zero-score state. No
    additional cash head or trainable parameter is needed. The new mode is
    separate from historical per-stock ``score_entmax_cash`` checkpoints.
    """
    if logits.ndim != 2:
        raise ValueError("score-entmax-global-cash logits must have shape [B,S]")
    mask_bool = (
        torch.ones_like(logits, dtype=torch.bool)
        if mask is None
        else mask.to(device=logits.device, dtype=torch.bool)
    )
    if tuple(mask_bool.shape) != tuple(logits.shape):
        raise ValueError("score-entmax-global-cash mask must match logits")
    if short_mask is None:
        short_mask_bool = mask_bool
    else:
        short_mask_bool = short_mask.to(device=logits.device, dtype=torch.bool)
        if tuple(short_mask_bool.shape) != tuple(logits.shape):
            raise ValueError("score-entmax-global-cash short mask must match logits")
        short_mask_bool = short_mask_bool & mask_bool

    clean = torch.nan_to_num(logits.float(), nan=0.0, posinf=0.0, neginf=0.0)
    legal_scores = torch.where(
        short_mask_bool, clean, clean.clamp_min(0.0)
    ).masked_fill(~mask_bool, 0.0)
    evidence = legal_scores.abs()
    # Entmax is translation invariant. Centering before bisection keeps the
    # threshold resolvable when one finite score is much larger than the rest.
    centered_evidence = evidence - evidence.max(dim=1, keepdim=True).values
    relative = _masked_entmax15(centered_evidence, mask_bool).float()
    # Divide numerator and denominator by the row maximum. This avoids an
    # overflowing score sum while preserving the exact q/(1+q) allocation.
    scale = evidence.max(dim=1, keepdim=True).values.clamp_min(1.0)
    scaled_scores = legal_scores / scale
    scaled_evidence = evidence / scale
    scaled_q = (relative * scaled_evidence).sum(dim=1, keepdim=True)
    weights = (relative * scaled_scores) / (scale.reciprocal() + scaled_q)
    weights = weights.masked_fill(~mask_bool, 0.0)
    gross = weights.abs().sum(dim=1, keepdim=True)
    # Rounding of thousands of FP32 positions must not exceed the unit L1 cap.
    weights = weights * torch.minimum(torch.ones_like(gross), gross.clamp_min(1.0).reciprocal())
    if not return_parts:
        return weights
    gross = weights.abs().sum(dim=1)
    return weights, {
        "score_entmax_global_relative_alloc": relative,
        "score_entmax_global_evidence": scaled_q.squeeze(1) * scale.squeeze(1),
        "score_entmax_global_risk_fraction": gross,
        "score_entmax_global_cash_fraction": (1.0 - gross).clamp_min(0.0),
        "implicit_cash_weight": (1.0 - gross).clamp_min(0.0),
    }


def masked_score_entmax_bounded_cash_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    short_mask: torch.Tensor | None = None,
    return_parts: bool = False,
) -> torch.Tensor | tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Allocate signed conviction without letting raw scale collapse selection.

    The historical score-entmax cash output feeds ``abs(score)`` to entmax and
    then multiplies its allocation by a second function of the same magnitude.
    A large outlier therefore wins twice: it sharpens the selector and receives
    a larger per-leg conviction.  Exact board-lot recovery can amplify that
    feedback into a nearly single-name portfolio.

    This map first bounds every legal magnitude as ``c = a / (1 + a)``.  It
    uses ``entmax15(c)`` for relative allocation and emits
    ``w_i = p_i * score_i / (1 + a_i)``.  Score sign still chooses direction,
    common score scale still changes risky gross and residual cash, and the
    existing score head remains the only trainable output.  Since ``c`` lies in
    ``[0, 1)``, raw score scale alone cannot create an unbounded selector gap.
    At the all-zero state the output is all cash and has a finite nonzero score
    gradient through the uniform legal entmax allocation.
    """

    if logits.ndim != 2:
        raise ValueError("score-entmax-bounded-cash logits must have shape [B,S]")
    mask_bool = (
        torch.ones_like(logits, dtype=torch.bool)
        if mask is None
        else mask.to(device=logits.device, dtype=torch.bool)
    )
    if tuple(mask_bool.shape) != tuple(logits.shape):
        raise ValueError("score-entmax-bounded-cash mask must match logits")
    if short_mask is None:
        short_mask_bool = mask_bool
    else:
        short_mask_bool = short_mask.to(device=logits.device, dtype=torch.bool)
        if tuple(short_mask_bool.shape) != tuple(logits.shape):
            raise ValueError(
                "score-entmax-bounded-cash short mask must match logits"
            )
        short_mask_bool = short_mask_bool & mask_bool

    clean = torch.nan_to_num(logits.float(), nan=0.0, posinf=0.0, neginf=0.0)
    legal_scores = torch.where(
        short_mask_bool, clean, clean.clamp_min(0.0)
    ).masked_fill(~mask_bool, 0.0)
    evidence = legal_scores.abs()
    conviction = evidence / (1.0 + evidence)
    # Entmax is translation invariant. Centering keeps its threshold solver
    # well conditioned while retaining the bounded selector geometry.
    selector_logits = conviction - conviction.max(dim=1, keepdim=True).values
    relative = _masked_entmax15(selector_logits, mask_bool).float()
    signed_conviction = legal_scores / (1.0 + evidence)
    weights = (relative * signed_conviction).masked_fill(~mask_bool, 0.0)
    gross = weights.abs().sum(dim=1, keepdim=True)
    # The analytical map is already inside the unit L1 ball. Keep a final
    # floating-point guard for very wide rows.
    weights = weights * torch.minimum(
        torch.ones_like(gross), gross.clamp_min(1.0).reciprocal()
    )
    if not return_parts:
        return weights
    gross = weights.abs().sum(dim=1)
    return weights, {
        "score_entmax_bounded_relative_alloc": relative,
        "score_entmax_bounded_conviction": conviction,
        "score_entmax_bounded_risk_fraction": gross,
        "score_entmax_bounded_cash_fraction": (1.0 - gross).clamp_min(0.0),
        "implicit_cash_weight": (1.0 - gross).clamp_min(0.0),
    }


def masked_score_entmax_log_cash_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    short_mask: torch.Tensor | None = None,
    return_parts: bool = False,
    saved_relative_allocation: torch.Tensor | None = None,
) -> torch.Tensor | tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Allocate cash-aware scores with sublinear, unbounded stock selection.

    ``score_entmax_cash_v2`` lets raw magnitude control both selection and
    conviction, so an outlier can dominate twice.  The bounded variant removes
    that failure mode but caps every selector gap below one; in a universe with
    thousands of names this can leave too many sub-lot requests and suppress
    risky gross.  This map uses ``log1p(abs(score))`` as the entmax selector:
    it has unit slope at zero, grows only logarithmically for large evidence,
    and remains unbounded so genuinely separated names can leave the support.

    Final signed conviction remains ``score / (1 + abs(score))``.  The existing
    stock score therefore learns direction, sparse relative allocation, total
    gross, and residual cash without a cash token, trainable scalar, top-k, or
    exposure target.  At all-zero scores the portfolio is all cash with a
    finite nonzero score gradient through uniform legal allocation.
    """

    if logits.ndim != 2:
        raise ValueError("score-entmax-log-cash logits must have shape [B,S]")
    mask_bool = (
        torch.ones_like(logits, dtype=torch.bool)
        if mask is None
        else mask.to(device=logits.device, dtype=torch.bool)
    )
    if tuple(mask_bool.shape) != tuple(logits.shape):
        raise ValueError("score-entmax-log-cash mask must match logits")
    if short_mask is None:
        short_mask_bool = mask_bool
    else:
        short_mask_bool = short_mask.to(device=logits.device, dtype=torch.bool)
        if tuple(short_mask_bool.shape) != tuple(logits.shape):
            raise ValueError("score-entmax-log-cash short mask must match logits")
        short_mask_bool = short_mask_bool & mask_bool

    clean = torch.nan_to_num(logits.float(), nan=0.0, posinf=0.0, neginf=0.0)
    legal_scores = torch.where(
        short_mask_bool, clean, clean.clamp_min(0.0)
    ).masked_fill(~mask_bool, 0.0)
    evidence = legal_scores.abs()
    selector_evidence = torch.log1p(evidence)
    selector_logits = (
        selector_evidence - selector_evidence.max(dim=1, keepdim=True).values
    )
    relative = _masked_entmax15(
        selector_logits, mask_bool, saved_probabilities=saved_relative_allocation,
    ).float()
    signed_conviction = legal_scores / (1.0 + evidence)
    weights = (relative * signed_conviction).masked_fill(~mask_bool, 0.0)
    gross = weights.abs().sum(dim=1, keepdim=True)
    weights = weights * torch.minimum(
        torch.ones_like(gross), gross.clamp_min(1.0).reciprocal()
    )
    if not return_parts:
        return weights
    gross = weights.abs().sum(dim=1)
    return weights, {
        "score_entmax_log_relative_alloc": relative,
        "score_entmax_log_selector_evidence": selector_evidence,
        "score_entmax_log_risk_fraction": gross,
        "score_entmax_log_cash_fraction": (1.0 - gross).clamp_min(0.0),
        "implicit_cash_weight": (1.0 - gross).clamp_min(0.0),
    }


def masked_score_entmax_scale_separated_cash_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    short_mask: torch.Tensor | None = None,
    return_parts: bool = False,
    dense_backward: bool = False,
    implicit_backward: bool = False,
) -> torch.Tensor | tuple[torch.Tensor, dict[str, torch.Tensor]]:
    """Choose sparse stock legs by score shape and cash by raw score strength.

    Let ``a_i`` be the magnitude of each legally signed score and ``r`` its
    cross-sectional RMS over active stocks. Entmax-1.5 sees only ``a_i / r``;
    consequently a common positive rescaling of every stock score changes the
    risky budget without changing which stocks receive relative allocation.
    If ``p = entmax15(a/r)`` and ``q = sum(p_i*a_i)``, the signed target is
    ``w_i = p_i*z_i/(1+q)``. Thus gross is ``q/(1+q)``, zero scores request all
    cash yet retain a score gradient, and no trainable cash parameter is added.
    RMS is calculated after the legal/short mask and with max scaling to avoid
    overflow; the numerical floor matters only near the all-zero state.
    """
    if logits.ndim != 2:
        raise ValueError("score-entmax-scale-separated-cash logits must have shape [B,S]")
    mask_bool = (
        torch.ones_like(logits, dtype=torch.bool)
        if mask is None
        else mask.to(device=logits.device, dtype=torch.bool)
    )
    if tuple(mask_bool.shape) != tuple(logits.shape):
        raise ValueError("score-entmax-scale-separated-cash mask must match logits")
    if short_mask is None:
        short_mask_bool = mask_bool
    else:
        short_mask_bool = short_mask.to(device=logits.device, dtype=torch.bool)
        if tuple(short_mask_bool.shape) != tuple(logits.shape):
            raise ValueError("score-entmax-scale-separated-cash short mask must match logits")
        short_mask_bool = short_mask_bool & mask_bool

    clean = torch.nan_to_num(logits.float(), nan=0.0, posinf=0.0, neginf=0.0)
    legal_scores = torch.where(
        short_mask_bool, clean, clean.clamp_min(0.0)
    ).masked_fill(~mask_bool, 0.0)
    evidence = legal_scores.abs()
    scale = evidence.max(dim=1, keepdim=True).values.clamp_min(1.0)
    scaled_evidence = evidence / scale
    active_count = mask_bool.sum(dim=1, keepdim=True).clamp_min(1).float()
    shape_rms_sq_scaled = scaled_evidence.square().sum(dim=1, keepdim=True) / active_count
    numerical_floor = torch.finfo(torch.float32).eps
    # Clamping before sqrt is required: sqrt(0) followed by a denominator
    # clamp still leaves an infinite derivative in the zero-score backward.
    shape_rms_scaled = shape_rms_sq_scaled.clamp_min(numerical_floor**2).sqrt()
    shape = scaled_evidence / shape_rms_scaled
    relative = _masked_entmax15(
        shape - shape.max(dim=1, keepdim=True).values, mask_bool,
        implicit_backward=implicit_backward,
    ).float()

    scaled_q = (relative * scaled_evidence).sum(dim=1, keepdim=True)
    weights = (relative * (legal_scores / scale)) / (scale.reciprocal() + scaled_q)
    weights = weights.masked_fill(~mask_bool, 0.0)
    gross = weights.abs().sum(dim=1, keepdim=True)
    weights = weights * torch.minimum(torch.ones_like(gross), gross.clamp_min(1.0).reciprocal())
    if dense_backward and torch.is_grad_enabled():
        # Declared surrogate: executed actions remain exactly sparse. A dense
        # smooth allocator supplies discovery gradients before entmax support
        # selection. Physical sub-lot secants provide the missing payoff signal.
        # RMS-normalized maxima can approach sqrt(S). A raw-shape softmax
        # then saturates at the real 2,757-stock width, reducing discovery
        # gradients below Adam's epsilon despite passing small-shape checks.
        # log1p keeps the proxy's odds linear in evidence and gives every
        # legal zero-score stock finite discovery credit. The hard entmax
        # allocation and every executed action above remain unchanged.
        dense_relative = torch.softmax(
            shape.log1p().masked_fill(~mask_bool, torch.finfo(shape.dtype).min), dim=1
        ).masked_fill(~mask_bool, 0.0)
        dense_q = (dense_relative * scaled_evidence).sum(dim=1, keepdim=True)
        dense = dense_relative * (legal_scores / scale) / (scale.reciprocal() + dense_q)
        weights = weights.detach() + (dense - dense.detach())
    if not return_parts:
        return weights
    gross = weights.abs().sum(dim=1)
    return weights, {
        "score_entmax_scale_separated_relative_alloc": relative,
        "score_entmax_scale_separated_shape_rms": (
            torch.where(
                shape_rms_sq_scaled > 0.0,
                shape_rms_scaled,
                torch.zeros_like(shape_rms_scaled),
            ) * scale
        ).squeeze(1),
        "score_entmax_scale_separated_evidence": (scaled_q * scale).squeeze(1),
        "score_entmax_scale_separated_risk_fraction": gross,
        "score_entmax_scale_separated_cash_fraction": (1.0 - gross).clamp_min(0.0),
        "implicit_cash_weight": (1.0 - gross).clamp_min(0.0),
    }


def masked_l1_projection_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    long_only: bool = False,
    radius: float = 1.0,
    eps: float = 1e-12,
    scale_by_active_count: bool = False,
) -> torch.Tensor:
    """Project raw holdings onto the masked L1 ball ``sum(abs(w)) <= radius``.

    Rows already inside the legal set are preserved, so cash remains possible.
    Rows outside the set are soft-thresholded; this gives exact zeros and keeps
    the long/short ratio unconstrained apart from the gross exposure cap.

    ``scale_by_active_count`` gives each raw score an average-position meaning:
    before projection, score ``1`` on every active asset is one unit of gross
    exposure, independent of universe width.  This is essential for large,
    time-varying universes.  Without it, an O(1) score head produces O(S) raw
    gross exposure, so almost every row is pinned to the L1 boundary and the
    sparse projection active set supplies a discontinuous, mostly-zero
    gradient.  The option is explicit and disabled by default to preserve
    historical checkpoint semantics.
    """
    with profile_range("portfolio.projection_l1"):
        if mask is None:
            mask_bool = torch.ones_like(logits, dtype=torch.bool)
        else:
            mask_bool = mask.to(device=logits.device, dtype=torch.bool)
        clean = torch.nan_to_num(logits.float(), nan=0.0)
        clean = clean.masked_fill(~mask_bool, 0.0)
        if long_only:
            clean = clean.clamp_min(0.0)
        if scale_by_active_count:
            active_count = mask_bool.sum(dim=1, keepdim=True).clamp_min(1)
            clean = clean / active_count.to(dtype=clean.dtype)

        abs_clean = clean.abs()
        l1 = abs_clean.sum(dim=1, keepdim=True)
        # Fill on the destination device so CUDA Graph capture never stages a CPU scalar.
        radius_t = clean.new_full((), max(0.0, float(radius)))
        inside = l1 <= (radius_t + float(eps))

        sorted_abs = torch.sort(abs_clean, dim=1, descending=True).values
        cssv = sorted_abs.cumsum(dim=1)
        idx = torch.arange(1, clean.size(1) + 1, device=clean.device, dtype=clean.dtype).view(1, -1)
        support = sorted_abs * idx > (cssv - radius_t)
        rho = support.sum(dim=1, keepdim=True).clamp_min(1)
        theta = (cssv.gather(1, rho.long() - 1) - radius_t) / rho.to(dtype=clean.dtype)
        projected = clean.sign() * (abs_clean - theta).clamp_min(0.0)
        projected = torch.where(inside, clean, projected)
        projected = projected.masked_fill(~mask_bool, 0.0)
        # The sort/threshold projection is evaluated in FP32 for the recurrent
        # finance boundary.  With extremely large but finite logits, subtracting
        # two O(1e15) values can leave an O(1e7) cancellation residual.  Enforce
        # the public L1-ball invariant after projection so one pathological row
        # can never create an unbounded order request or misleading artifact.
        projected_l1 = projected.abs().sum(dim=1, keepdim=True)
        legal_scale = torch.minimum(
            torch.ones_like(projected_l1),
            radius_t / projected_l1.clamp_min(float(eps)),
        )
        projected = projected * legal_scale
        # Portfolio weights feed recurrent fee, funding, turnover, and NAV
        # accounting.  Keep that public boundary in FP32 under FP16/BF16 AMP;
        # casting the already-FP32 projection back to an autocast dtype loses
        # small holdings before the ledger sees them.  Preserve the caller's
        # dtype for ordinary FP32/FP64 use so non-AMP numerical contracts do
        # not change.
        if logits.dtype in {torch.float16, torch.bfloat16}:
            return projected
        return projected.to(dtype=logits.dtype)


def masked_softsign_l1_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    long_only: bool = False,
    eps: float = PORTFOLIO_L1_EPS,
) -> torch.Tensor:
    """Backward-compatible explicit softsign + L1 normalizer."""
    return masked_activation_l1_weights(
        logits,
        mask,
        long_only=long_only,
        activation="softsign",
        eps=eps,
    )


def masked_tanh_l1_weights(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    long_only: bool = False,
    eps: float = PORTFOLIO_L1_EPS,
) -> torch.Tensor:
    """Backward-compatible explicit tanh + L1 normalizer."""
    return masked_activation_l1_weights(
        logits,
        mask,
        long_only=long_only,
        activation="tanh",
        eps=eps,
    )


def dual_branch_softmax(
    logits: torch.Tensor,
    mask: torch.Tensor | None,
    *,
    activation: str | None = None,
) -> torch.Tensor:
    return masked_activation_l1_weights(logits, mask, long_only=False, activation=activation)
