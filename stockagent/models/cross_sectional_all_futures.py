"""Full cash-stock context policy with a fixed all-TAIFEX action axis."""

from __future__ import annotations

import math
from typing import Any

import torch
from torch import nn

from stockagent.data.tw_futures_portfolio_daily import (
    FUTURES_MODEL_FEATURE_COLUMNS,
    TAIFEX_FUTURES_PORTFOLIO_FIXED_SLOT_COUNT,
)
from stockagent.data.tw_stock_context_futures_portfolio import (
    TW_STOCK_CONTEXT_FUTURES_CURRENT_OPEN_MODEL_FEATURE_COLUMNS,
    TW_STOCK_CONTEXT_FUTURES_DENOMINATION_FEATURE_COLUMNS,
    TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS,
    TW_STOCK_CONTEXT_FUTURES_PRIOR_MARKET_FEATURE_COLUMNS,
)
from stockagent.data.tw_futures_decision_clock import OPENING_REFERENCE_FEATURES
from stockagent.data.tw_futures_issuer_route import ROUTED_SCORE_MODES
from stockagent.data.tw_futures_margin import FUTURES_RESIDUAL_SIGNAL_COLUMNS
from stockagent.models.normalization import (
    finite_mask_fill_value,
    masked_cross_sectional_mean_finite,
)
from stockagent.models.futures_account_policy import (
    FUTURES_ACCOUNT_OBSERVATION_COLUMNS,
    FUTURES_ACCOUNT_STATE_COLUMNS,
    pack_futures_account_policy,
)
from stockagent.models.transformer_base_portfolio import (
    PortfolioRMSNorm,
    TransformerBasePortfolioModel,
)


CROSS_SECTIONAL_ALL_FUTURES_LEGACY_MODEL_CONTRACT_VERSION = 2
CROSS_SECTIONAL_ALL_FUTURES_MODEL_CONTRACT_VERSION = 3
CROSS_SECTIONAL_ALL_FUTURES_CURRENT_OPEN_MODEL_CONTRACT_VERSION = 4
CROSS_SECTIONAL_ALL_FUTURES_EXECUTOR_QUANTIZED_MODEL_CONTRACT_VERSION = 5
CROSS_SECTIONAL_ALL_FUTURES_RMS_MODEL_CONTRACT_VERSION = 6


class CrossSectionalAllFuturesModel(TransformerBasePortfolioModel):
    """Read all stock histories and emit a versioned fixed futures action axis.

    Every stock/ETF futures token first receives a learned gated residual from
    its own cash-underlying embedding. Four learned market queries then read
    the union of stock embeddings and causal prior-session futures tokens, and
    every future reads those market summaries before its scalar action head.
    Complexity remains linear in the two universes rather than quadratic in
    ``stocks + futures``.
    """

    def __init__(
        self,
        *args: Any,
        futures_product_capacity: int = 1024,
        futures_slot_count: int = TAIFEX_FUTURES_PORTFOLIO_FIXED_SLOT_COUNT,
        futures_joint_market_tokens: int = 4,
        futures_denomination_aware_output: bool = False,
        futures_denomination_hard_projection: bool | None = None,
        futures_current_open_feature: bool = False,
        futures_margin_budget_output: bool = False,
        futures_feature_rms_normalization: bool = False,
        futures_flat_action_initialization: bool = False,
        futures_notional_score_coordinates: bool = False,
        futures_margin_amount_context: bool = False,
        futures_causal_account_policy: bool = False,
        futures_account_state_feedback: bool = True,
        futures_net_notional_cap: float | None = None,
        futures_beta_notional_cap: float | None = None,
        futures_residual_signal_context: bool = False,
        futures_market_only_score_mode: str = "off",
        futures_market_gross_budget: str = "full",
        futures_underlying_score: str = "off",
        futures_issuer_route_path: str | None = None,
        futures_issuer_route_sha256: str | None = None,
        futures_horizon_manifest_path: str | None = None,
        futures_horizon_manifest_sha256: str | None = None,
        futures_hierarchy_mode: str = "off",
        futures_hierarchy_initial_gain: float = 0.0,
        futures_hierarchy_manifest_path: str | None = None,
        futures_hierarchy_manifest_sha256: str | None = None,
        futures_opening_reference_feature: bool = False,
        futures_denomination_reference_capital: float = 10_000_000.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        from stockagent.data.tw_futures_portfolio_daily import futures_slot_layout_version
        futures_slot_layout_version(futures_slot_count)
        self.futures_slot_count = int(futures_slot_count)
        if int(futures_product_capacity) < 2:
            raise ValueError("futures_product_capacity must be at least two")
        if int(futures_joint_market_tokens) < 1:
            raise ValueError("futures_joint_market_tokens must be positive")
        reference_capital = float(futures_denomination_reference_capital)
        if not math.isfinite(reference_capital) or reference_capital <= 0.0:
            raise ValueError("futures_denomination_reference_capital must be positive")
        del self.score_head

        feature_dim = len(FUTURES_MODEL_FEATURE_COLUMNS)
        self.futures_feature_rms_normalization = bool(
            futures_feature_rms_normalization
        )
        if self.futures_feature_rms_normalization:
            self.register_buffer(
                "futures_feature_rms_scale",
                torch.ones(feature_dim - 1, dtype=torch.float32),
            )
            self.register_buffer(
                "futures_feature_active_mask",
                torch.ones(feature_dim - 1, dtype=torch.bool),
            )
        self.futures_product_capacity = int(futures_product_capacity)
        self.futures_denomination_aware_output = bool(
            futures_denomination_aware_output
        )
        self.futures_denomination_hard_projection = (
            self.futures_denomination_aware_output
            if futures_denomination_hard_projection is None
            else bool(futures_denomination_hard_projection)
        )
        if (
            self.futures_denomination_hard_projection
            and not self.futures_denomination_aware_output
        ):
            raise ValueError(
                "futures denomination hard projection requires denomination context"
            )
        self.futures_current_open_feature = bool(futures_current_open_feature)
        self.futures_margin_budget_output = bool(futures_margin_budget_output)
        self.futures_margin_amount_context = bool(futures_margin_amount_context)
        self.futures_causal_account_policy = bool(futures_causal_account_policy)
        self.futures_net_notional_cap = futures_net_notional_cap
        self.futures_beta_notional_cap = futures_beta_notional_cap
        self.futures_residual_signal_context = bool(futures_residual_signal_context)
        self.futures_market_only_score_mode = futures_market_only_score_mode
        self.futures_market_gross_budget = futures_market_gross_budget
        if futures_underlying_score not in ({"off", "own", "rotated"} | ROUTED_SCORE_MODES) or (
            futures_underlying_score != "off" and futures_market_only_score_mode == "off"
        ):
            raise ValueError("an underlying score requires the market-only futures policy")
        self.futures_underlying_score = futures_underlying_score
        if futures_market_gross_budget not in {"full", "fixed_quarter", "learned_quarter"} or (
            futures_market_gross_budget != "full" and futures_market_only_score_mode == "off"
        ):
            raise ValueError("futures gross margin budgets require market-only L1 scores")
        if futures_market_only_score_mode not in {"off", "absolute", "relative"} or (
            futures_market_only_score_mode != "off" and
            (not self.futures_causal_account_policy or futures_account_state_feedback
             or self.portfolio_output_mode != "projection_l1")
        ):
            raise ValueError("market-only scores require causal L1 with state feedback disabled")
        if self.futures_residual_signal_context and not self.futures_causal_account_policy:
            raise ValueError("residual signals require the causal margin account policy")
        if futures_beta_notional_cap is not None and (
            isinstance(futures_beta_notional_cap, bool) or not math.isfinite(futures_beta_notional_cap)
            or futures_beta_notional_cap < 0 or futures_net_notional_cap is not None
            or not self.futures_causal_account_policy
        ):
            raise ValueError('beta notional cap requires a causal account policy and no net cap')
        if futures_net_notional_cap is not None and (
            isinstance(futures_net_notional_cap, bool) or not math.isfinite(futures_net_notional_cap)
            or futures_net_notional_cap < 0 or not self.futures_causal_account_policy
        ):
            raise ValueError('prior net notional cap requires a causal account policy and a finite nonnegative cap')
        self.futures_opening_reference_feature = bool(futures_opening_reference_feature)
        if self.futures_opening_reference_feature and not self.futures_causal_account_policy:
            raise ValueError("opening references require the causal margin account policy")
        if self.futures_causal_account_policy and (
            not self.futures_margin_budget_output or not self.futures_margin_amount_context
            or self.futures_current_open_feature or self.futures_denomination_hard_projection
            or self.portfolio_output_mode not in {"score_entmax_log_cash", "projection_l1"}
            or self.center_long_short_logits or futures_flat_action_initialization
        ):
            raise ValueError("causal account policy requires a prior-only uncentered margin allocation")
        if self.futures_causal_account_policy and self.portfolio_output_mode == "projection_l1" and (
            self.projection_l1_scale_by_active_count or futures_net_notional_cap is not None
            or futures_beta_notional_cap is not None
        ):
            raise ValueError("causal Projection L1 requires the unscaled signed L1 ball without a second exposure cap")
        if self.futures_margin_amount_context and not self.futures_margin_budget_output:
            raise ValueError("margin amount context requires a dated-margin policy")
        self.futures_notional_score_coordinates = bool(futures_notional_score_coordinates)
        if self.futures_notional_score_coordinates and (
            not self.futures_margin_budget_output
            or not (self.portfolio_output_mode == "score_entmax_log_cash"
                    or self.futures_causal_account_policy and self.portfolio_output_mode == "projection_l1")
            or self.center_long_short_logits
        ):
            raise ValueError("notional score coordinates require an uncentered margin allocation")
        if self.futures_margin_budget_output and (
            self.futures_current_open_feature or self.futures_denomination_aware_output
        ):
            raise ValueError("margin budgeting uses only its prior-observable margin context")
        self.futures_margin_encoder = (
            nn.Linear(2 + int(self.futures_margin_amount_context), self.d_model, bias=False)
            if self.futures_margin_budget_output else None
        )
        if (
            self.futures_current_open_feature
            and not self.futures_denomination_aware_output
        ):
            raise ValueError(
                "current futures OPEN feature requires denomination-aware output"
            )
        self.futures_denomination_reference_capital = reference_capital
        self.futures_continuous_encoder = nn.Sequential(
            nn.Linear(feature_dim - 1, self.d_model),
            nn.SiLU(),
            PortfolioRMSNorm(self.d_model),
        )
        self.futures_product_embedding = nn.Embedding(
            self.futures_product_capacity,
            self.d_model,
        )
        self.futures_slot_embedding = nn.Embedding(
            self.futures_slot_count,
            self.d_model,
        )
        self.futures_underlying_norm = PortfolioRMSNorm(self.d_model)
        self.futures_underlying_projection = nn.Linear(
            self.d_model,
            self.d_model,
            bias=False,
        )
        self.futures_underlying_gate = nn.Linear(self.d_model * 2, 1)
        nn.init.constant_(self.futures_underlying_gate.bias, -1.0)
        self.futures_joint_market_queries = nn.Parameter(
            torch.empty(1, int(futures_joint_market_tokens), self.d_model)
        )
        nn.init.normal_(
            self.futures_joint_market_queries,
            mean=0.0,
            std=self.d_model ** -0.5,
        )
        heads = min(4, self.d_model)
        while self.d_model % heads != 0:
            heads -= 1
        self.futures_joint_norm = PortfolioRMSNorm(self.d_model)
        self.futures_market_attention = nn.MultiheadAttention(
            self.d_model,
            heads,
            dropout=0.0,
            batch_first=True,
        )
        self.futures_read_attention = nn.MultiheadAttention(
            self.d_model,
            heads,
            dropout=0.0,
            batch_first=True,
        )
        self.futures_post_norm = PortfolioRMSNorm(self.d_model)
        self.futures_ffn = nn.Sequential(
            nn.Linear(self.d_model, self.d_model * 2),
            nn.SiLU(),
            nn.Linear(self.d_model * 2, self.d_model),
        )
        self.futures_action_head = nn.Linear(self.d_model, 1)
        if futures_flat_action_initialization:
            if not self.futures_margin_budget_output or self.portfolio_output_mode != "score_entmax_log_cash":
                raise ValueError("flat futures initialization requires the margin score_entmax_log_cash policy")
            # Zero scores map to cash with a nonzero action derivative. Only
            # this last affine map is zeroed: its random upstream features
            # break symmetry, and the backbone receives gradients after the
            # first head update. Checkpoint loads still restore trained values.
            nn.init.zeros_(self.futures_action_head.weight)
            nn.init.zeros_(self.futures_action_head.bias)
        if self.futures_denomination_aware_output:
            self.futures_denomination_encoder = nn.Sequential(
                nn.Linear(2, self.d_model),
                nn.SiLU(),
                PortfolioRMSNorm(self.d_model),
            )
        else:
            self.futures_denomination_encoder = None
        if self.futures_current_open_feature:
            self.futures_current_open_encoder = nn.Sequential(
                nn.Linear(1, self.d_model),
                nn.SiLU(),
                PortfolioRMSNorm(self.d_model),
            )
        else:
            self.futures_current_open_encoder = None
        self.register_buffer(
            "futures_slot_indices",
            torch.arange(self.futures_slot_count),
            persistent=False,
        )
        # Allocate last: enabling feedback preserves the original seed's base
        # policy parameters. Zero only the new residual, never the action head.
        self.futures_account_response_head = None
        if self.futures_causal_account_policy and futures_account_state_feedback:
            head_device = self.futures_action_head.weight.device
            devices = [head_device.index] if head_device.type == "cuda" else []
            # The zero residual also preserves the subsequent dropout RNG.
            with torch.random.fork_rng(devices=devices):
                self.futures_account_response_head = nn.Linear(
                    self.d_model, len(FUTURES_ACCOUNT_STATE_COLUMNS),
                    device=head_device, dtype=self.futures_action_head.weight.dtype,
                )
                nn.init.zeros_(self.futures_account_response_head.weight)
                nn.init.zeros_(self.futures_account_response_head.bias)
        self.futures_opening_reference_encoder = (
            nn.Linear(len(OPENING_REFERENCE_FEATURES), self.d_model, bias=False,
                      device=self.futures_action_head.weight.device, dtype=self.futures_action_head.weight.dtype)
            if self.futures_opening_reference_feature else None
        )
        self.futures_gross_budget_head = None
        self.futures_horizon_policy = None
        if futures_horizon_manifest_path is not None:
            if (futures_market_only_score_mode != "absolute" or futures_market_gross_budget != "fixed_quarter"
                    or not self.futures_margin_amount_context or futures_underlying_score != "off"):
                raise ValueError("incompatible futures session opportunity policy")
            from stockagent.models.futures_horizon_policy import FuturesSessionOpportunity
            self.futures_horizon_policy = FuturesSessionOpportunity(
                self.d_model, self.futures_slot_count, futures_horizon_manifest_path, futures_horizon_manifest_sha256
            )
        if futures_market_gross_budget == "learned_quarter":
            weight = self.futures_action_head.weight
            devices = [weight.device.index] if weight.is_cuda else []
            with torch.random.fork_rng(devices=devices):
                self.futures_gross_budget_head = nn.Linear(
                    self.d_model, 1, device=weight.device, dtype=weight.dtype)
                nn.init.zeros_(self.futures_gross_budget_head.weight)
                nn.init.zeros_(self.futures_gross_budget_head.bias)
        self.futures_residual_signal_encoder = None
        # A zero-initialized linear skip gives each issuer one learned signed
        # score without perturbing the control's weights or dropout RNG.
        self.futures_underlying_score_weight = (
            nn.Parameter(self.futures_action_head.weight.new_zeros((1, self.d_model)))
            if futures_underlying_score != "off" else None
        )
        if self.futures_residual_signal_context:
            # Preserve the control's initial policy and dropout stream. The
            # new input learns immediately through a zero linear residual.
            head_device = self.futures_action_head.weight.device
            devices = [head_device.index] if head_device.type == "cuda" else []
            with torch.random.fork_rng(devices=devices):
                self.futures_residual_signal_encoder = nn.Linear(
                    len(FUTURES_RESIDUAL_SIGNAL_COLUMNS), self.d_model, bias=False,
                    device=head_device, dtype=self.futures_action_head.weight.dtype)
                nn.init.zeros_(self.futures_residual_signal_encoder.weight)

        self.futures_feature_hierarchy = None
        if futures_hierarchy_mode != "off":
            from stockagent.models.futures_feature_hierarchy import FuturesFeatureHierarchy
            weight=self.futures_action_head.weight
            with torch.random.fork_rng(devices=[weight.device.index] if weight.is_cuda else []):
                self.futures_feature_hierarchy=FuturesFeatureHierarchy(
                    self.d_model,futures_hierarchy_mode,futures_hierarchy_manifest_path,
                    futures_hierarchy_manifest_sha256,self.num_symbols,
                    initial_gain=futures_hierarchy_initial_gain)

        self.futures_issuer_route = None
        self.issuer_preference_logit = (
            nn.Parameter(torch.zeros((), dtype=torch.float32, device=self.futures_action_head.weight.device))
            if futures_underlying_score == "own_learned_preference" else None
        )
        if futures_underlying_score in ROUTED_SCORE_MODES:
            from stockagent.models.futures_issuer_route import PreferredIssuerRoute
            self.futures_issuer_route = PreferredIssuerRoute(
                futures_issuer_route_path, futures_issuer_route_sha256, self.num_symbols, self.futures_slot_count)

    def _linked_issuer_scores(self, stock, safe_indices, valid, preferred=None):
        score = torch.nn.functional.linear(stock, self.futures_underlying_score_weight).squeeze(-1).float()
        if preferred is not None:
            if preferred.shape != valid.shape:
                raise ValueError("issuer route must match the dated candidate axis")
            front = torch.where(valid & preferred, score.gather(1, safe_indices), 0.0)
            if self.futures_underlying_score == "own_preferred":
                return front
        counts = torch.zeros_like(score).scatter_add(1, safe_indices, valid.to(score.dtype))
        if self.futures_underlying_score == "rotated":
            # Negative control: rotate the same set of present issuers by one.
            # The ordering is the fixed cash-symbol axis, independent of outcomes.
            indices = torch.arange(score.size(1), device=score.device)
            present = torch.where(counts > 0, indices, -1)
            last_seen = present.cummax(dim=1).values
            previous = torch.cat((last_seen[:, -1:], last_seen[:, :-1]), dim=1)
            previous = torch.where(previous >= 0, previous, last_seen[:, -1:]).clamp_min(0)
            score = score.gather(1, previous)
        # Each issuer gets one score in total across available dated contracts.
        per_contract = (score / counts.clamp_min(1)).gather(1, safe_indices)
        split = torch.where(valid, per_contract, 0.0)
        if preferred is None:
            return split
        # A single global degree of freedom, common to all dates and issuers.
        # Both endpoints distribute one signed score per eligible issuer.
        fraction = 0.5 if self.issuer_preference_logit is None else self.issuer_preference_logit.sigmoid()
        return torch.lerp(split, front, fraction)

    def set_futures_feature_rms_normalizer(
        self,
        scale: torch.Tensor,
        active_mask: torch.Tensor,
    ) -> None:
        """Install the canonical train-fitted scale for continuous futures fields.

        Product IDs, linked-stock indices and denomination metadata are not
        part of this 17-column normalization ABI. Persistent buffers preserve
        exactly the same transform during checkpoint inference and resume.
        """

        if not self.futures_feature_rms_normalization:
            raise RuntimeError("futures feature RMS normalization is disabled")
        normalized_scale = torch.as_tensor(
            scale, dtype=torch.float32, device=self.futures_feature_rms_scale.device
        ).reshape(-1)
        normalized_active = torch.as_tensor(
            active_mask, dtype=torch.bool,
            device=self.futures_feature_active_mask.device,
        ).reshape(-1)
        width = len(FUTURES_MODEL_FEATURE_COLUMNS) - 1
        if normalized_scale.numel() != width or normalized_active.numel() != width:
            raise ValueError("futures RMS scale/mask must match continuous feature width")
        if not bool(torch.isfinite(normalized_scale).all().item()) or bool(
            (normalized_scale <= 0).any().item()
        ):
            raise ValueError("futures RMS scales must be finite and positive")
        with torch.no_grad():
            self.futures_feature_rms_scale.copy_(normalized_scale)
            self.futures_feature_active_mask.copy_(normalized_active)

    def _normalize_futures_continuous_features(
        self, features: torch.Tensor,
    ) -> torch.Tensor:
        if not self.futures_feature_rms_normalization:
            return features
        # Normalize before AMP casts, and preserve the missing/unseen zero
        # sentinel. In particular, future-only source launches cannot activate
        # randomly initialized feature columns in a completed earlier fold.
        clean = torch.nan_to_num(features.float(), nan=0.0, posinf=0.0, neginf=0.0)
        scaled = clean / self.futures_feature_rms_scale
        return scaled.masked_fill(~self.futures_feature_active_mask, 0.0)

    def _require_futures_context(
        self,
        context: dict[str, torch.Tensor],
        *,
        batch_size: int,
        device: torch.device,
    ) -> tuple[torch.Tensor, torch.Tensor]:
        features = context.get("candidate_features")
        mask = context.get("candidate_mask")
        base_features = len(FUTURES_MODEL_FEATURE_COLUMNS)
        prior_features = len(TW_STOCK_CONTEXT_FUTURES_PRIOR_MARKET_FEATURE_COLUMNS)
        expected_features = len(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS)
        current_open_features = len(
            TW_STOCK_CONTEXT_FUTURES_CURRENT_OPEN_MODEL_FEATURE_COLUMNS
        )
        margin_features = expected_features + 2 + int(self.futures_margin_amount_context)
        if self.futures_causal_account_policy:
            margin_features += len(FUTURES_ACCOUNT_OBSERVATION_COLUMNS)
        if self.futures_beta_notional_cap is not None:
            margin_features += 1
        if self.futures_residual_signal_context:
            margin_features += len(FUTURES_RESIDUAL_SIGNAL_COLUMNS)
        if self.futures_opening_reference_feature:
            margin_features += len(OPENING_REFERENCE_FEATURES)
        if features is None or mask is None:
            raise ValueError(
                "all-futures candidate_features and candidate_mask must be paired"
            )
        if (
            features.ndim != 3
            or tuple(features.shape[:2])
            != (batch_size, self.futures_slot_count)
            or int(features.size(-1))
            not in {
                base_features,
                prior_features,
                expected_features,
                current_open_features,
                margin_features,
            }
        ):
            raise ValueError(
                "all-futures candidate_features must have shape "
                f"[B,{self.futures_slot_count},"
                f"{base_features}, {prior_features}, {expected_features}, "
                f"{current_open_features}, or {margin_features}], "
                f"got {tuple(features.shape)}"
            )
        if tuple(mask.shape) != tuple(features.shape[:2]):
            raise ValueError(f"all-futures candidate_mask must match [B,{self.futures_slot_count}]")
        features = features.to(device=device)
        feature_width = int(features.size(-1))
        if self.futures_margin_budget_output != (feature_width == margin_features):
            raise ValueError("margin action/context contract mismatch")
        if self.futures_current_open_feature and feature_width != current_open_features:
            raise ValueError(
                "current futures OPEN model requires its current OPEN gap context"
            )
        if self.futures_causal_account_policy and feature_width != margin_features:
            raise ValueError("causal account policy requires its prior-observation sidecar")
        if (
            self.futures_denomination_aware_output
            and not self.futures_current_open_feature
            and feature_width != expected_features
        ):
            raise ValueError(
                "denomination-aware all-futures output requires current group, "
                "tier, and one-contract cash context"
            )
        return features, mask.to(device=device, dtype=torch.bool)

    def _denomination_aware_group_projection(
        self,
        weights: torch.Tensor,
        candidate_mask: torch.Tensor,
        denomination_features: torch.Tensor,
    ) -> tuple[torch.Tensor, dict[str, torch.Tensor]]:
        """Hard group denomination in forward, stable identity STE backward.

        Every valid standard/mini pair is one economic exposure group.  The
        raw L1-ball request is netted within that group, rounded down to an
        integer number of the cheapest member's fully collateralized cash
        denomination, and divided back across the still-present members only
        so the downstream exact executor sees the same aggregate request.
        Rounding down can only release cash; it never renormalizes another
        group and never applies a top-K selection.
        """

        if int(denomination_features.size(-1)) != len(
            TW_STOCK_CONTEXT_FUTURES_DENOMINATION_FEATURE_COLUMNS
        ):
            raise ValueError("invalid all-futures denomination feature width")
        slots = int(weights.size(1))
        group_index = torch.round(denomination_features[..., 0]).to(torch.int64)
        group_index = group_index.clamp(0, slots - 1)
        one_contract_cash = denomination_features[..., 2].to(dtype=weights.dtype)
        valid_member = (
            candidate_mask
            & torch.isfinite(one_contract_cash)
            & (one_contract_cash > 0.0)
        )
        member_f = valid_member.to(dtype=weights.dtype)
        group_count = torch.zeros_like(weights).scatter_add(
            1, group_index, member_f
        )
        raw_group = torch.zeros_like(weights).scatter_add(
            1,
            group_index,
            torch.where(valid_member, weights, torch.zeros_like(weights)),
        )
        group_minimum_cash = torch.full_like(weights, float("inf")).scatter_reduce(
            1,
            group_index,
            torch.where(
                valid_member,
                one_contract_cash,
                torch.full_like(one_contract_cash, float("inf")),
            ),
            reduce="amin",
            include_self=True,
        )
        minimum_weight = (
            group_minimum_cash / self.futures_denomination_reference_capital
        )
        valid_group = (
            (group_count > 0.0)
            & torch.isfinite(minimum_weight)
            & (minimum_weight > 0.0)
        )
        safe_minimum = torch.where(
            valid_group, minimum_weight, torch.ones_like(minimum_weight)
        )
        units = raw_group.abs() / safe_minimum
        rounding_epsilon = torch.finfo(weights.dtype).eps * units.clamp_min(1.0) * 8.0
        whole_units = torch.floor(units + rounding_epsilon)
        hard_group = torch.sign(raw_group) * whole_units * safe_minimum
        # Exact denomination owns forward.  Backward remains the identity with
        # respect to the continuous group request, including inside a floor
        # plateau, so the optimizer can learn to cross the one-contract edge.
        straight_through_group = raw_group + (hard_group - raw_group).detach()
        straight_through_group = torch.where(
            valid_group,
            straight_through_group,
            torch.zeros_like(straight_through_group),
        )
        count_by_member = group_count.gather(1, group_index).clamp_min(1.0)
        projected = torch.where(
            valid_member,
            straight_through_group.gather(1, group_index) / count_by_member,
            torch.zeros_like(weights),
        )
        return projected, {
            "futures_raw_group_actions": raw_group,
            "futures_denomination_group_actions": straight_through_group,
            "futures_group_minimum_contract_weight": torch.where(
                valid_group, minimum_weight, torch.zeros_like(minimum_weight)
            ),
            "futures_valid_denomination_group": valid_group,
        }

    def _portfolio_outputs_from_stock_embeddings(
        self,
        z_stock: torch.Tensor,
        mask_bool: torch.Tensor,
        aux: dict[str, torch.Tensor],
        *,
        temperature: float | torch.Tensor | None = None,
        return_aux: bool | None = None,
        return_scores: bool = False,
        portfolio_context: dict[str, torch.Tensor] | None = None,
        _risk_calibration_inputs_only: bool = False,
    ):
        if _risk_calibration_inputs_only:
            raise ValueError("stock-futures output does not support cash-stock risk calibration inputs")
        if portfolio_context is None:
            raise ValueError(
                "cross_sectional_all_futures requires causal futures context"
            )
        stock_mask = mask_bool.to(device=z_stock.device, dtype=torch.bool)
        if tuple(stock_mask.shape) != tuple(z_stock.shape[:2]):
            raise ValueError("stock mask must match encoded stock embeddings [B,S]")
        if self.futures_feature_hierarchy is not None:
            if "hierarchy_row" not in portfolio_context:
                raise ValueError("dated hierarchy requires its verified stock-panel row")
            z_stock=self.futures_feature_hierarchy(z_stock,stock_mask,portfolio_context["hierarchy_row"])
        candidate_features, candidate_mask = self._require_futures_context(
            portfolio_context,
            batch_size=int(z_stock.size(0)),
            device=z_stock.device,
        )

        base_feature_count = len(FUTURES_MODEL_FEATURE_COLUMNS)
        prior_feature_count = len(
            TW_STOCK_CONTEXT_FUTURES_PRIOR_MARKET_FEATURE_COLUMNS
        )
        has_underlying_channel = int(candidate_features.size(-1)) >= (
            prior_feature_count
        )
        has_denomination_channels = int(candidate_features.size(-1)) >= len(
            TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS
        )
        has_current_open_channel = int(candidate_features.size(-1)) == len(
            TW_STOCK_CONTEXT_FUTURES_CURRENT_OPEN_MODEL_FEATURE_COLUMNS
        )
        base_candidate_features = candidate_features[..., :base_feature_count]
        underlying_indices = (
            torch.round(candidate_features[..., base_feature_count]).to(
                dtype=torch.long
            )
            if has_underlying_channel
            else torch.full(
                candidate_mask.shape,
                -1,
                device=candidate_mask.device,
                dtype=torch.long,
            )
        )
        product_ids = torch.nan_to_num(
            base_candidate_features[..., 0],
            nan=0.0,
            posinf=0.0,
            neginf=0.0,
        ).round().to(dtype=torch.long)
        product_ids = product_ids.clamp(0, self.futures_product_capacity - 1)
        futures_tokens = self.futures_continuous_encoder(
            self._normalize_futures_continuous_features(
                base_candidate_features[..., 1:]
            ).to(dtype=z_stock.dtype)
        )
        futures_tokens = (
            futures_tokens
            + self.futures_product_embedding(product_ids)
            + self.futures_slot_embedding(self.futures_slot_indices)[None, :, :]
        )
        if self.futures_margin_encoder is not None:
            margin_start = len(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS)
            ratio_start = margin_start + int(self.futures_margin_amount_context)
            margin_context = candidate_features[..., ratio_start:ratio_start + 2].float()
            if self.futures_margin_amount_context:
                amount_fraction = candidate_features[..., margin_start:margin_start + 1].float() / self.futures_denomination_reference_capital
                margin_context = torch.cat((margin_context, amount_fraction), dim=-1)
            margin_context = torch.log(margin_context.clamp_min(1.0e-8)).clamp(-18.0, 4.0)
            futures_tokens = futures_tokens + self.futures_margin_encoder(
                margin_context.to(dtype=z_stock.dtype)
            ).masked_fill(~candidate_mask.unsqueeze(-1), 0.0)
        denomination_features = (
            candidate_features[
                ...,
                prior_feature_count : prior_feature_count
                + len(TW_STOCK_CONTEXT_FUTURES_DENOMINATION_FEATURE_COLUMNS),
            ]
            if has_denomination_channels
            else None
        )
        if self.futures_denomination_encoder is not None:
            if denomination_features is None:
                raise ValueError(
                    "denomination-aware all-futures output requires denomination context"
                )
            denomination_cash = denomination_features[..., 2].float()
            valid_denomination = (
                candidate_mask
                & torch.isfinite(denomination_cash)
                & (denomination_cash > 0.0)
            )
            log_cash_fraction = torch.log(
                (
                    denomination_cash
                    / self.futures_denomination_reference_capital
                ).clamp_min(1.0e-8)
            ).clamp(-18.0, 4.0)
            candidate_tier = torch.nan_to_num(
                denomination_features[..., 1].float(),
                nan=0.0,
                posinf=0.0,
                neginf=0.0,
            ).clamp(0.0, 1.0)
            denomination_token = self.futures_denomination_encoder(
                torch.stack((log_cash_fraction, candidate_tier), dim=-1).to(
                    dtype=z_stock.dtype
                )
            )
            futures_tokens = futures_tokens + torch.where(
                valid_denomination.unsqueeze(-1),
                denomination_token,
                torch.zeros_like(denomination_token),
            )
        if self.futures_current_open_encoder is not None:
            if not has_current_open_channel:
                raise ValueError(
                    "current futures OPEN model requires its current OPEN gap context"
                )
            current_open_gap = torch.nan_to_num(
                candidate_features[..., -1].float(),
                nan=0.0,
                posinf=0.0,
                neginf=0.0,
            ).clamp(-1.0, 1.0)
            current_open_token = self.futures_current_open_encoder(
                current_open_gap.unsqueeze(-1).to(dtype=z_stock.dtype)
            )
            futures_tokens = futures_tokens + torch.where(
                candidate_mask.unsqueeze(-1),
                current_open_token,
                torch.zeros_like(current_open_token),
            )
        if self.futures_residual_signal_encoder is not None:
            signal_start = (len(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS)
                + 2 + int(self.futures_margin_amount_context)
                + len(FUTURES_ACCOUNT_OBSERVATION_COLUMNS)
                + int(self.futures_beta_notional_cap is not None))
            signals = candidate_features[..., signal_start:signal_start+len(FUTURES_RESIDUAL_SIGNAL_COLUMNS)]
            signal_token = self.futures_residual_signal_encoder(signals.to(dtype=z_stock.dtype))
            futures_tokens = futures_tokens + signal_token.masked_fill(~candidate_mask.unsqueeze(-1), 0.)
        if self.futures_opening_reference_encoder is not None:
            reference = candidate_features[..., -len(OPENING_REFERENCE_FEATURES):].to(dtype=z_stock.dtype)
            reference_token = self.futures_opening_reference_encoder(reference)
            futures_tokens = futures_tokens + reference_token.masked_fill(~candidate_mask.unsqueeze(-1), 0.)
        valid_underlying = (
            (underlying_indices >= 0)
            & (underlying_indices < int(z_stock.size(1)))
            & candidate_mask
        )
        safe_underlying = underlying_indices.clamp(0, int(z_stock.size(1)) - 1)
        linked_stock = z_stock.gather(
            1,
            safe_underlying.unsqueeze(-1).expand(-1, -1, self.d_model),
        )
        valid_underlying = valid_underlying & stock_mask.gather(1, safe_underlying)
        linked_stock = linked_stock.masked_fill(
            ~valid_underlying.unsqueeze(-1),
            0.0,
        )
        linked_delta = self.futures_underlying_projection(
            self.futures_underlying_norm(linked_stock)
        )
        underlying_gate = torch.sigmoid(
            self.futures_underlying_gate(
                torch.cat((futures_tokens, linked_delta), dim=-1)
            )
        )
        futures_tokens = futures_tokens + torch.where(
            valid_underlying.unsqueeze(-1),
            underlying_gate * linked_delta,
            torch.zeros_like(linked_delta),
        )
        clean_stock = z_stock.masked_fill(~stock_mask.unsqueeze(-1), 0.0)
        clean_futures = futures_tokens.masked_fill(
            ~candidate_mask.unsqueeze(-1), 0.0
        )
        joint_mask = torch.cat((stock_mask, candidate_mask), dim=-1)
        joint = torch.cat((clean_stock, clean_futures), dim=1)
        joint = self.futures_joint_norm(joint)
        queries = self.futures_joint_market_queries.expand(
            int(joint.size(0)), -1, -1
        )
        market_tokens, _ = self.futures_market_attention(
            queries,
            joint,
            joint,
            key_padding_mask=~joint_mask,
            need_weights=False,
        )
        futures_delta, _ = self.futures_read_attention(
            clean_futures,
            market_tokens,
            market_tokens,
            need_weights=False,
        )
        futures_joint = clean_futures + futures_delta
        futures_joint = futures_joint + self.futures_ffn(
            self.futures_post_norm(futures_joint)
        )
        futures_joint = futures_joint.masked_fill(
            ~candidate_mask.unsqueeze(-1), 0.0
        )
        scores = torch.nan_to_num(
            self.futures_action_head(futures_joint).squeeze(-1).float(),
            nan=0.0,
            posinf=20.0,
            neginf=-20.0,
        )
        if self.futures_underlying_score_weight is not None:
            preferred = None
            if self.futures_issuer_route is not None:
                preferred = self.futures_issuer_route(portfolio_context["hierarchy_row"])
            scores = scores + self._linked_issuer_scores(z_stock, safe_underlying, valid_underlying, preferred)
        opportunity_budget = None
        if self.futures_horizon_policy is not None:
            if "hierarchy_row" not in portfolio_context or denomination_features is None:
                raise ValueError("missing dated futures opportunity or prior cash requirement")
            initial = candidate_features[..., margin_start].float()
            ratio = candidate_features[..., ratio_start].float()
            valid = candidate_mask & (initial > 0) & (ratio > 0)
            notional = initial / ratio.clamp_min(1.e-12)
            roundtrip = (denomination_features[..., 2].float() / notional.clamp_min(1.e-8) - 1).clamp_min(0)
            scores, opportunity_budget = self.futures_horizon_policy(
                futures_joint, scores, portfolio_context["hierarchy_row"], valid, roundtrip
            )
        if temperature is None:
            temp = scores.new_tensor(self.default_temperature)
        elif isinstance(temperature, torch.Tensor):
            temp = temperature.to(device=scores.device, dtype=scores.dtype)
        else:
            temp = scores.new_tensor(float(temperature))
        temp = temp.clamp_min(0.05)
        centered_scores = (
            scores - masked_cross_sectional_mean_finite(scores, candidate_mask)
            if self.center_long_short_logits
            else scores
        )
        target_logits = (centered_scores / temp).masked_fill(
            ~candidate_mask, 0.0
        )
        if self.futures_market_only_score_mode == "relative":
            # Remove the common score in notional coordinates. A single eligible
            # contract retains its learned direction. Account rules own final quantities.
            peers = candidate_mask.sum(dim=-1, keepdim=True)
            mean = target_logits.sum(dim=-1, keepdim=True) / peers.clamp_min(1)
            target_logits = (target_logits - torch.where(peers > 1, mean, 0.0)).masked_fill(~candidate_mask, 0.0)
        if self.futures_notional_score_coordinates:
            # q*=w*E/IM amplifies an unscaled score's local derivative by N/IM.
            # r=known_IM/prior_notional makes that derivative proportional to
            # E/prior_notional near zero. r>0 is invertible, so reachable margin
            # budgets remain unchanged. Current OPEN and future returns never
            # enter this coordinate transform; masked slots contribute zero.
            margin_to_notional = candidate_features[..., ratio_start].float().masked_fill(
                ~candidate_mask, 0.0
            )
            target_logits = target_logits * margin_to_notional
        action_aux: dict[str, torch.Tensor] = {}
        if self.portfolio_output_mode == "logits":
            weights = target_logits
        else:
            weights, action_aux = self._postprocess_flat_target_logits(
                target_logits,
                candidate_mask,
                output_mode=self.portfolio_output_mode,
                portfolio_activation=self.portfolio_activation,
                return_parts=bool(
                    return_aux is True
                    or (
                        return_aux is None
                        and self.return_aux
                        and self.return_aux_details
                    )
                ),
            )
        if self.futures_denomination_hard_projection:
            if denomination_features is None:
                raise ValueError(
                    "denomination-aware all-futures output requires denomination context"
                )
            raw_projected_weights = weights
            weights, denomination_aux = self._denomination_aware_group_projection(
                raw_projected_weights,
                candidate_mask,
                denomination_features,
            )
            action_aux = {
                **action_aux,
                **denomination_aux,
                "futures_pre_denomination_actions": raw_projected_weights,
            }
        weights = weights.masked_fill(~candidate_mask, 0.0)
        if self.futures_gross_budget_head is not None:
            token = torch.where(candidate_mask.any(dim=-1, keepdim=True), market_tokens.mean(dim=1), 0.0)
            # FP32 sigmoid starts at exactly the fixed control's quarter budget.
            budget = torch.sigmoid(self.futures_gross_budget_head(token).float() - math.log(3.0))
            weights = weights * budget
        elif self.futures_market_gross_budget == "fixed_quarter":
            weights = weights * 0.25
        if opportunity_budget is not None:
            weights = weights * opportunity_budget
        market_weights = weights
        if self.futures_market_only_score_mode != "off":
            weights = torch.stack((market_weights.float(), candidate_mask.float()), dim=-1)
        elif self.futures_causal_account_policy:
            if self.futures_account_response_head is None:
                coefficients = target_logits.new_zeros((*target_logits.shape, len(FUTURES_ACCOUNT_STATE_COLUMNS)))
            else:
                coefficient_temperature = temp if temp.ndim == 0 else temp.unsqueeze(-1)
                coefficients = self.futures_account_response_head(futures_joint).float() / coefficient_temperature
                if self.futures_notional_score_coordinates:
                    coefficients = coefficients * margin_to_notional.unsqueeze(-1)
            known_initial = candidate_features[..., margin_start].float()
            ratio = candidate_features[..., ratio_start].float()
            known_notional = torch.where(ratio > 0, known_initial / ratio.clamp_min(1e-12), 0.0)
            known_maintenance = known_initial * candidate_features[..., ratio_start + 1].float()
            # Prior one-contract cash = notional + roundtrip commission/tax.
            cash_requirement = denomination_features[..., 2].float()
            known_side_cost = ((cash_requirement - known_notional) / 2).clamp_min(0)
            observation_start = ratio_start + 2
            weights = pack_futures_account_policy(
                market_weights, target_logits, coefficients, candidate_mask,
                known_notional, known_initial, known_maintenance, known_side_cost,
                candidate_features[..., observation_start], candidate_features[..., observation_start + 1],
                net_notional_cap=self.futures_net_notional_cap,
                beta_notional_cap=self.futures_beta_notional_cap,
                prior_beta=(candidate_features[..., observation_start + 2]
                            if self.futures_beta_notional_cap is not None else None),
                output_mode=self.portfolio_output_mode,
            )
        reported_scores = scores.masked_fill(
            ~candidate_mask,
            finite_mask_fill_value(scores),
        )
        if return_scores:
            return weights, reported_scores

        include_aux = bool(
            return_aux is True or (return_aux is None and self.return_aux)
        )
        if include_aux:
            output_aux = dict(aux)
            output_aux.update(action_aux)
            output_aux.update(
                {
                    "z_stock": clean_stock,
                    "futures_token_embedding": futures_joint,
                    "futures_candidate_mask": candidate_mask,
                    "futures_action_scores": scores,
                    "futures_actions": market_weights,
                    "futures_underlying_link_mask": valid_underlying,
                    "futures_underlying_gate": underlying_gate.masked_fill(
                        ~valid_underlying.unsqueeze(-1),
                        0.0,
                    ),
                    "gross_exposure": market_weights.abs().sum(dim=-1),
                    "implicit_cash_weight": (
                        1.0 - market_weights.abs().sum(dim=-1)
                    ).clamp_min(0.0),
                }
            )
            if return_aux is True:
                return weights, reported_scores, output_aux
            return {
                "weights": weights,
                "scores": reported_scores,
                "aux": output_aux,
                **output_aux,
            }
        return weights


__all__ = [
    "CROSS_SECTIONAL_ALL_FUTURES_CURRENT_OPEN_MODEL_CONTRACT_VERSION",
    "CROSS_SECTIONAL_ALL_FUTURES_LEGACY_MODEL_CONTRACT_VERSION",
    "CROSS_SECTIONAL_ALL_FUTURES_MODEL_CONTRACT_VERSION",
    "CROSS_SECTIONAL_ALL_FUTURES_RMS_MODEL_CONTRACT_VERSION",
    "CrossSectionalAllFuturesModel",
]
