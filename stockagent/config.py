from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
from dataclasses import MISSING, asdict, dataclass, field, fields, is_dataclass
from datetime import date
import fnmatch
from functools import lru_cache
import math
from pathlib import Path
import re
from threading import RLock
from typing import Any, get_args, get_type_hints

import yaml

from stockagent.backtest.tw_execution import (
    TW_CARRYING_EXECUTION_MODES,
    TaiwanFeeSchedule,
    TaiwanMarginShortSchedule,
    normalize_execution_mode,
)
from stockagent.backtest.tw_commission_rebate_policy import (
    normalize_commission_rebate_timing,
)
from stockagent.backtest.tw_derivatives_cost_policy import (
    FuturesCostSchedule,
    OptionDayCostSchedule,
)
from stockagent.data.tw_index_futures import (
    normalize_taifex_index_futures_product,
)
from stockagent.data.tw_day_trade_execution import (
    DAILY_PROXY_PRICE_LEGACY,
    DAILY_PROXY_PRICE_OFFICIAL,
    DAY_TRADE_MINUTE_EXECUTION_POLICY_FULL_VOLUME,
    DAY_TRADE_MINUTE_EXECUTION_POLICY_SCHEDULED,
    normalize_day_trade_minute_execution_policy,
    normalize_day_trade_daily_proxy_price_policy,
)
from stockagent.data.walkforward import normalize_lookback_context, normalize_year_boundary_mode
from stockagent.data.crypto_exchange_scope import validate_crypto_exchange_scope
from stockagent.portfolio_contract import (
    DEFAULT_PORTFOLIO_ACTIVATION,
    normalize_portfolio_activation,
    normalize_portfolio_output_mode,
)

_CONFIG_INHERITANCE_KEYS = ("base_config", "base_configs", "extends", "inherits")

# Permanent model-input denylist. These TW public families are current snapshots
# without an immutable point-in-time archive. Keep their source columns for data
# provenance, but never allow them into a model feature schema.
FORBIDDEN_SNAPSHOT_ONLY_FEATURE_PATTERNS = (
    "twpub_monthly_revenue_*",
    "twpub_cumulative_revenue_yoy",
    "twpub_financial_*",
    "twpub_insider_*",
    "twpub_borrow_*",
    "twpub_sbl_*",
    "twpub_short_sale_available_*",
    "twpub_tdcc_*",
    "twpub_company_*",
)
DAY_TRADE_OPEN_GAP_FEATURE = "next_session_open_gap_logret"

# The first multi-action execution contract is deliberately narrow.  These are
# the two model families whose final stock scorer has an explicit action-channel
# axis; every other model still emits one scalar target per symbol.
_TW_PHASE_HEAD_MODEL_NAMES = frozenset(
    {
        "transformer_base_portfolio",
        "transformer_base_portfolio_model",
        "flash_transformer_portfolio",
        "scalable_transformer_portfolio",
        "multi_axis_transformer_portfolio",
        "tbp",
        "financial_transformer",
        "financial_transformer_model",
        "financial_token_transformer",
        "financial_tokenized_transformer",
    }
)
_TW_FINANCIAL_PHASE_HEAD_MODEL_NAMES = frozenset(
    {
        "financial_transformer",
        "financial_transformer_model",
        "financial_token_transformer",
        "financial_tokenized_transformer",
    }
)
_EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES = frozenset(
    {
        "executable_portfolio_transformer",
        "executable_portfolio_transformer_model",
        "execution_aware_portfolio_transformer",
    }
)

# Keep this synchronized with the canonical phase-action boundary in
# stockagent.training.loss.risk_aware_loss.  Rank/factor/autoencoder objectives
# need a different label and attribution contract for [T,P,S] actions and must
# not silently flatten or select one phase.
_TW_PHASE_RETURN_OBJECTIVES = frozenset(
    {
        "log_utility",
        "log_util",
        "kelly",
        "growth",
        "mean_log_return",
    }
)
_ANNUAL_TRAJECTORY_OBJECTIVES = frozenset({
    "trajectory_sharpe", "trajectory_return", "trajectory_sortino", "trajectory_mdd",
    "trajectory_calmar",
    "trajectory_pcgrad_return", "trajectory_mgda_return",
    "trajectory_pcgrad_parameter", "trajectory_mgda_parameter",
    "trajectory_mgda_l2_parameter", "trajectory_mgda_l2_return",
    "trajectory_config_l2_parameter", "trajectory_dibs_l2_1_parameter", "trajectory_dibs_l2_5_parameter",
    "trajectory_upgrad_log_l2_parameter",
})
_FUTURES_PARAMETER_MGDA = "trajectory_mgda_l2_parameter"
_FUTURES_UNIT_MGDA = frozenset({_FUTURES_PARAMETER_MGDA, "trajectory_mgda_l2_return"})
FUTURES_MARKET_GROWTH_OBJECTIVES = frozenset({
    "trajectory_tx_independent_growth", "trajectory_tx_multihorizon_growth", "trajectory_tx_regime_growth",
    "trajectory_tx_downside_shortfall",
})
_FUTURES_DATED_ADJOINTS = _FUTURES_UNIT_MGDA | FUTURES_MARKET_GROWTH_OBJECTIVES
_TW_INDEX_FUTURES_MODEL_NAMES = frozenset(
    {
        "cross_sectional_index_futures",
        "cross_sectional_index_futures_model",
        "tw_index_futures",
    }
)
_TW_STOCK_CONTEXT_ALL_FUTURES_MODEL_NAMES = frozenset(
    {
        "cross_sectional_all_futures",
        "cross_sectional_all_futures_model",
        "tw_stock_context_futures_portfolio",
    }
)
_TW_INDEX_DERIVATIVES_DAY_MODEL_NAMES = frozenset(
    {
        "cross_sectional_index_derivatives_day",
        "cross_sectional_index_derivatives_day_model",
        "tw_index_derivatives_day",
    }
)
_TW_OPTION_TICK_EXECUTION_MODES = frozenset(
    {"tw_index_options_tick_long", "tw_index_options_tick_short"}
)
_TW_OPTION_TICK_MODEL_NAMES = frozenset(
    {
        "transformer_base_portfolio",
        "transformer_base_portfolio_model",
        "flash_transformer_portfolio",
        "scalable_transformer_portfolio",
        "multi_axis_transformer_portfolio",
        "tbp",
    }
)


def _validate_crypto_perpetual_mode_contract(
    *,
    execution_mode: str,
    frequency: object,
    loss_type: object,
    buy_fee_rate: object,
    sell_fee_rate: object,
    use_tw_public_rules: object,
    portfolio_output_mode: object,
    stateful_proximal_allocator: object,
    proximal_cost_multiplier: object,
    execution_minute_utc: object,
    optimizer_step_per_trajectory: object = False,
    announced_exit_unlimited_volume: object = False,
) -> None:
    """Keep the daily Bybit carrying account on one explicit contract."""

    if execution_mode != "crypto_perpetual":
        if bool(announced_exit_unlimited_volume):
            raise ValueError(
                "trading.crypto_announced_exit_unlimited_volume requires "
                "trading.execution_mode='crypto_perpetual'"
            )
        if bool(optimizer_step_per_trajectory):
            raise ValueError(
                "crypto_optimizer_step_per_trajectory requires "
                "trading.execution_mode='crypto_perpetual'"
            )
        return
    if _normalized_contract_name(frequency) not in {"daily", "1d", "day"}:
        raise ValueError(
            "crypto_perpetual requires trading.frequency='daily' for the "
            "00:00 UTC decision/execution carrying ledger"
        )
    if _normalized_contract_name(loss_type) not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            "crypto_perpetual currently requires canonical path-dependent log utility"
        )
    official_vip0_taker_fee = 0.00055
    if any(
        abs(float(value) - official_vip0_taker_fee) > 1.0e-12
        for value in (buy_fee_rate, sell_fee_rate)
    ):
        raise ValueError(
            "crypto_perpetual Bybit baseline requires buy_fee_rate and "
            "sell_fee_rate = 0.00055 (0.055% taker per executed side)"
        )
    if bool(use_tw_public_rules):
        raise ValueError("crypto_perpetual cannot consume Taiwan execution rules")
    output_mode = normalize_portfolio_output_mode(str(portfolio_output_mode))
    if output_mode not in {
        "logits",
        "l1",
        "cash_l1",
        "learned_cash",
        "score_entmax_cash_v2",
        "projection_l1",
    }:
        raise ValueError(
            "crypto_perpetual requires a signed target-weight compatible model output"
        )
    if bool(stateful_proximal_allocator) and float(proximal_cost_multiplier) <= 0.0:
        raise ValueError(
            "crypto_perpetual stateful proximal allocation requires a positive "
            "crypto_proximal_cost_multiplier"
        )
    if int(execution_minute_utc) not in {0, 5}:
        raise ValueError(
            "crypto_perpetual crypto_execution_minute_utc must be 0 or 5"
        )


def _validate_tw_minute_mode_contract(
    *,
    execution_mode: str,
    frequency: object,
    model_name: object,
    loss_type: object,
    long_only: object,
    use_tw_public_rules: object,
    tw_public_feature_path: object,
    daily_context_panel_meta: object,
    daily_guidance_path: object,
    portfolio_output_mode: object,
    gross_exposure: object,
    maximum_name_weight: object,
    outside_cash_logit: object,
    first_decision_minute: object,
    last_entry_minute: object,
    last_decision_minute: object,
    force_session_close: object,
) -> None:
    """Fail closed before daily semantics can leak into one-minute training."""

    if execution_mode != "tw_minute":
        return
    if _normalized_contract_name(frequency) not in {"minute", "1m", "1_minute"}:
        raise ValueError(
            "trading.execution_mode='tw_minute' requires trading.frequency='minute'"
        )
    if _normalized_contract_name(model_name) not in _TW_PHASE_HEAD_MODEL_NAMES:
        raise ValueError(
            "tw_minute requires transformer_base_portfolio or financial_transformer; "
            "the minute runner consumes one scalar score per symbol and does not "
            "flatten a carrying-mode phase head"
        )
    if _normalized_contract_name(loss_type) not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            "tw_minute currently supports only the canonical path-dependent "
            "log-utility objective"
        )
    if not bool(long_only) and (
        not bool(use_tw_public_rules) or not str(tw_public_feature_path or "").strip()
    ):
        raise ValueError(
            "tw_minute long/short requires data.use_tw_public_rules=true and a "
            "point-in-time data.tw_public_feature_path; do not project today's "
            "sell-first eligibility backward"
        )
    output_mode = normalize_portfolio_output_mode(str(portfolio_output_mode))
    if output_mode not in {
        "logits",
        "l1",
        "cash_l1",
        "learned_cash",
        "projection_l1",
    }:
        raise ValueError(
            "tw_minute requires the active model portfolio_output_mode to be "
            "'logits', 'l1', 'cash_l1', 'learned_cash', or 'projection_l1'"
        )
    guided = bool(str(daily_guidance_path or "").strip())
    if guided:
        if not str(daily_context_panel_meta or "").strip():
            raise ValueError(
                "tw_minute daily-model guidance requires "
                "data.minute_daily_context_panel_meta so the minute policy can "
                "condition on the guide without repeating it on every minute bar"
            )
        if output_mode != "logits":
            raise ValueError(
                "tw_minute daily-model guidance requires the active model "
                "portfolio_output_mode='logits'; logits parameterize a [0,1] "
                "exposure gate while the daily model owns direction and sizing"
            )
        if float(gross_exposure) != 1.0:
            raise ValueError(
                "tw_minute daily-model guidance requires "
                "trading.tw_minute_gross_exposure=1.0; the signed daily guide "
                "already owns the portfolio-wide L1 risk budget"
            )
        if maximum_name_weight is not None or outside_cash_logit is not None:
            raise ValueError(
                "tw_minute daily-model guidance must preserve the daily target "
                "weights; disable the minute per-name cap and outside-cash logit"
            )
    if output_mode in {"l1", "cash_l1", "learned_cash", "projection_l1"}:
        if float(gross_exposure) != 1.0:
            raise ValueError(
                "tw_minute pre-normalized portfolio output already emits the "
                "daily day-trade allocation and requires "
                "trading.tw_minute_gross_exposure=1.0"
            )
        if maximum_name_weight is not None or outside_cash_logit is not None:
            raise ValueError(
                "tw_minute pre-normalized portfolio output must preserve its "
                "model allocation before execution masks; disable the minute "
                "per-name cap and legacy outside-cash logits gate"
            )
    first = int(first_decision_minute)
    last_entry = int(last_entry_minute)
    last = int(last_decision_minute)
    if not 1 <= first <= last_entry < last <= 269:
        raise ValueError(
            "tw_minute decision contract requires "
            "1 <= first_decision_minute <= last_entry_minute < "
            "last_decision_minute <= 269"
        )
    if not bool(force_session_close):
        raise ValueError(
            "tw_minute must force_session_close=true; overnight inventory is outside "
            "the one-minute day-trade contract"
        )


def _normalized_contract_name(value: object) -> str:
    return str(value).strip().lower().replace("-", "_")


def _normalize_temporal_basis_input(value: object) -> str:
    normalized = _normalized_contract_name(value or "embedded")
    normalized = {
        "embedding": "embedded",
        "embeddings": "embedded",
        "latent": "embedded",
        "raw": "raw_features",
        "raw_feature": "raw_features",
        "features": "raw_features",
        "input": "input_features",
        "input_feature": "input_features",
        "ordinary_features": "input_features",
    }.get(normalized, normalized)
    if normalized not in {"embedded", "raw_features", "input_features"}:
        raise ValueError(
            "temporal_basis_input must be 'embedded', 'raw_features', or "
            "'input_features'"
        )
    return normalized


def _validate_executable_portfolio_transformer_contract(
    *,
    model_name: object,
    execution_mode: object,
    frequency: object,
    loss_type: object,
    long_only: object,
    min_trade_weight: object,
    max_turnover_ratio: object,
    max_volume_participation: object,
    volume_participation_equity: object,
    day_trade_unlimited_margin_conversion: object,
    short_capacity_limit_enabled: object,
    day_trade_minute_execution_root: object,
    day_trade_minute_execution_allow_daily_proxy: object,
    trading_portfolio_activation: object,
    loss_portfolio_activation: object,
    model_config: dict[str, Any],
    multitask_config: dict[str, Any],
) -> None:
    """Validate the rule-only contract of the execution-conditioned policy."""

    if _normalized_contract_name(model_name) not in (
        _EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES
    ):
        return
    if normalize_execution_mode(str(execution_mode)) != "tw_day_trade":
        raise ValueError(
            "executable_portfolio_transformer currently requires "
            "trading.execution_mode='tw_day_trade'"
        )
    if _normalized_contract_name(frequency) != "daily":
        raise ValueError(
            "executable_portfolio_transformer currently requires daily decisions"
        )
    minute_execution = day_trade_minute_execution_root is not None
    if minute_execution:
        if bool(day_trade_minute_execution_allow_daily_proxy):
            raise ValueError(
                "minute-executed executable_portfolio_transformer is a strict "
                "minute objective and requires "
                "data.day_trade_minute_execution_allow_daily_proxy=false"
            )
        if bool(day_trade_unlimited_margin_conversion):
            raise ValueError(
                "minute-executed executable_portfolio_transformer uses the "
                "minute tape's terminal margin conversion; the separate daily "
                "stateful-carry executor must remain disabled"
            )
    elif not bool(day_trade_unlimited_margin_conversion):
        raise ValueError(
            "daily OPEN/CLOSE executable_portfolio_transformer requires "
            "tw_day_trade_unlimited_margin_conversion=true"
        )
    if bool(short_capacity_limit_enabled):
        raise ValueError(
            "this executable_portfolio_transformer contract defines margin-short "
            "capacity as unbounded; set tw_short_capacity_limit_enabled=false"
        )
    if _normalized_contract_name(loss_type) not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            "executable_portfolio_transformer requires canonical net log utility"
        )
    if bool(long_only):
        raise ValueError(
            "executable_portfolio_transformer requires long/short actions"
        )
    if float(min_trade_weight) != 0.0:
        raise ValueError(
            "executable_portfolio_transformer forbids a model-side minimum weight"
        )
    if float(max_turnover_ratio) != 0.0:
        raise ValueError(
            "executable_portfolio_transformer leaves turnover to execution costs; "
            "trading.max_turnover_ratio must be 0"
        )
    max_participation = float(max_volume_participation)
    if not math.isfinite(max_participation) or not 0.0 < max_participation <= 1.0:
        raise ValueError(
            "executable_portfolio_transformer requires finite "
            "max_volume_participation in (0, 1]"
        )
    reference_equity = float(volume_participation_equity)
    if not math.isfinite(reference_equity) or reference_equity <= 0.0:
        raise ValueError(
            "executable_portfolio_transformer requires positive finite "
            "volume_participation_equity"
        )
    if normalize_portfolio_output_mode(
        str(model_config.get("portfolio_output_mode"))
    ) != "projection_l1":
        raise ValueError(
            "executable_portfolio_transformer requires portfolio_output_mode="
            "'projection_l1' so cash is an unforced L1-ball residual"
        )
    if bool(model_config.get("center_long_short_logits", True)):
        raise ValueError(
            "executable_portfolio_transformer forbids forced cross-sectional "
            "logit centering"
        )
    if not bool(model_config.get("projection_l1_scale_by_active_count", False)):
        raise ValueError(
            "executable_portfolio_transformer requires "
            "projection_l1_scale_by_active_count=true"
        )
    for field_name, raw_value in {
        "trading.portfolio_activation": trading_portfolio_activation,
        "training.loss_portfolio_activation": loss_portfolio_activation,
    }.items():
        if normalize_portfolio_activation(str(raw_value)) != "pre_normalized":
            raise ValueError(
                f"{field_name} must be 'pre_normalized' because the model "
                "already emits an L1-ball action"
            )
    preference_fields = (
        "rank_ic_weight",
        "return_rank_ic_weight",
        "direction_weight",
        "volatility_regime_weight",
        "concentration_weight",
        "net_exposure_weight",
    )
    enabled_preferences = [
        name
        for name in preference_fields
        if float(multitask_config.get(name, 0.0)) != 0.0
    ]
    if enabled_preferences:
        raise ValueError(
            "executable_portfolio_transformer accepts only realized net log "
            "utility plus execution rules; set these preference losses to 0: "
            + ", ".join(enabled_preferences)
        )


def _validate_tw_phase_mode_contract(
    *,
    execution_mode: str,
    model_name: object,
    loss_type: object,
    model_portfolio_output_mode: object,
    trading_portfolio_activation: object,
    loss_portfolio_activation: object,
    return_rank_ic_weight: object,
    direction_weight: object,
    explain_after_each_fold: object,
) -> None:
    """Fail closed before a phase action is interpreted as a scalar target."""

    if execution_mode not in TW_CARRYING_EXECUTION_MODES:
        return

    normalized_model = _normalized_contract_name(model_name)
    if normalized_model not in _TW_PHASE_HEAD_MODEL_NAMES:
        raise ValueError(
            f"trading.execution_mode={execution_mode!r} requires a model with "
            "an explicit phase-action head; supported training.model_name "
            "families are 'transformer_base_portfolio' and "
            f"'financial_transformer', got {model_name!r}"
        )
    normalized_objective = _normalized_contract_name(loss_type)
    if normalized_objective not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            f"trading.execution_mode={execution_mode!r} currently supports only "
            "canonical path-dependent log-utility objectives "
            f"{sorted(_TW_PHASE_RETURN_OBJECTIVES)}; rank, factor, "
            "autoencoder, and other scalar-target objectives are not defined "
            f"for phase actions, got training.loss_type={loss_type!r}"
        )

    unsupported_auxiliary_losses = {
        "training.multitask_loss.return_rank_ic_weight": float(return_rank_ic_weight),
        "training.multitask_loss.direction_weight": float(direction_weight),
    }
    enabled_unsupported_auxiliary_losses = [
        name for name, weight in unsupported_auxiliary_losses.items() if weight > 0.0
    ]
    if enabled_unsupported_auxiliary_losses:
        raise ValueError(
            f"trading.execution_mode={execution_mode!r} does not define a "
            "single daily cross-sectional rank or direction target for "
            "multi-phase [T,P,S] actions; "
            + ", ".join(enabled_unsupported_auxiliary_losses)
            + " must be 0"
        )
    if bool(explain_after_each_fold):
        raise ValueError(
            f"trading.execution_mode={execution_mode!r} does not yet support "
            "training.explain_after_each_fold: phase actions [B,P,S] need "
            "phase-labelled attribution, and the tw_overnight due-exit "
            "fraction is not a signed portfolio exposure"
        )

    output_mode = normalize_portfolio_output_mode(str(model_portfolio_output_mode))
    trading_activation = normalize_portfolio_activation(
        str(trading_portfolio_activation)
    )
    raw_loss_activation = _normalized_contract_name(loss_portfolio_activation)
    loss_activation = (
        trading_activation
        if raw_loss_activation in {"", "auto", "trading", "same", "same_as_trading"}
        else normalize_portfolio_activation(raw_loss_activation)
    )
    processed_output = output_mode != "logits"
    activations = {
        "trading.portfolio_activation": trading_activation,
        "training.loss_portfolio_activation": loss_activation,
    }
    if output_mode == "activation_l1":
        raise ValueError(
            f"trading.execution_mode={execution_mode!r} does not support "
            "portfolio_output_mode='activation_l1': the current phase model "
            "and resolved-action consumer share one portfolio_activation "
            "field, so pre_normalized consumption would silently replace the "
            "model activation with identity. Use portfolio_output_mode='l1' "
            "or 'logits' until those activation settings are separated."
        )
    if processed_output:
        mismatched = [
            name
            for name, activation in activations.items()
            if activation != "pre_normalized"
        ]
        if mismatched:
            raise ValueError(
                f"trading.execution_mode={execution_mode!r} with model "
                f"portfolio_output_mode={output_mode!r} already emits resolved "
                "phase actions; "
                + ", ".join(mismatched)
                + " must be 'pre_normalized' to prevent a second "
                "sigmoid/activation/L1 transform"
            )
    else:
        mismatched = [
            name
            for name, activation in activations.items()
            if activation == "pre_normalized"
        ]
        if mismatched:
            raise ValueError(
                f"trading.execution_mode={execution_mode!r} with model "
                "portfolio_output_mode='logits' emits unresolved raw phase "
                "logits; " + ", ".join(mismatched) + " cannot be 'pre_normalized'"
            )


def _validate_tw_index_futures_mode_contract(
    *,
    execution_mode: str,
    model_name: object,
    loss_type: object,
    return_rank_ic_weight: object,
    direction_weight: object,
    volatility_regime_weight: object,
    concentration_weight: object,
) -> None:
    """Reject scalar-stock objectives that have no futures exposure meaning."""

    if execution_mode != "tw_index_futures_day":
        return
    normalized_model = _normalized_contract_name(model_name)
    if normalized_model not in _TW_INDEX_FUTURES_MODEL_NAMES:
        raise ValueError(
            "trading.execution_mode='tw_index_futures_day' requires "
            "training.model_name='cross_sectional_index_futures'"
        )
    normalized_objective = _normalized_contract_name(loss_type)
    if normalized_objective not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            "tw_index_futures_day currently supports only canonical "
            f"log-utility objectives {sorted(_TW_PHASE_RETURN_OBJECTIVES)}"
        )
    unsupported = {
        "return_rank_ic_weight": float(return_rank_ic_weight),
        "direction_weight": float(direction_weight),
        "volatility_regime_weight": float(volatility_regime_weight),
        "concentration_weight": float(concentration_weight),
    }
    enabled = [name for name, value in unsupported.items() if value != 0.0]
    if enabled:
        raise ValueError(
            "tw_index_futures_day has one scalar TAIEX target and requires "
            "stock-level auxiliary loss weights to be zero: " + ", ".join(enabled)
        )


def _validate_tw_futures_portfolio_mode_contract(
    *,
    execution_mode: str,
    frequency: object,
    loss_type: object,
    max_volume_participation: object,
    buy_fee_rate: object,
    sell_fee_rate: object,
    lookback: object,
    integer_contracts: object,
    integer_initial_capital: object,
    max_turnover_ratio: object,
) -> None:
    if execution_mode not in {
        "tw_futures_portfolio_day",
        "tw_stock_context_futures_portfolio",
    }:
        return
    mode_label = execution_mode
    if _normalized_contract_name(frequency) not in {"daily", "day", "1d"}:
        raise ValueError(f"{mode_label} requires trading.frequency='daily'")
    allowed_objectives = _TW_PHASE_RETURN_OBJECTIVES
    if execution_mode == "tw_stock_context_futures_portfolio":
        allowed_objectives = allowed_objectives | _FUTURES_DATED_ADJOINTS
    if _normalized_contract_name(loss_type) not in allowed_objectives:
        raise ValueError(
            f"{mode_label} received an unsupported return objective"
        )
    integer_mode = bool(integer_contracts) and (
        execution_mode == "tw_stock_context_futures_portfolio"
    )
    participation = float(max_volume_participation)
    if integer_mode:
        if not math.isfinite(participation) or not (0.0 < participation <= 1.0):
            raise ValueError(
                f"{mode_label} integer execution requires causal prior-session "
                "max_volume_participation in (0,1]"
            )
        capital = float(integer_initial_capital)
        if not math.isfinite(capital) or capital <= 0.0:
            raise ValueError(
                "tw_futures_portfolio_integer_initial_capital must be finite "
                "and positive"
            )
        if float(max_turnover_ratio) != 0.0:
            raise ValueError(
                f"{mode_label} integer execution requires max_turnover_ratio=0; "
                "integer per-contract capacity is applied independently"
            )
    elif participation != 0.0:
        raise ValueError(
            f"{mode_label} continuous execution requires max_volume_participation=0; "
            "the public daily report has no causal opening depth"
        )
    if float(buy_fee_rate) != 0.0 or float(sell_fee_rate) != 0.0:
        raise ValueError(
            f"{mode_label} uses fixed per-contract commission; "
            "buy_fee_rate and sell_fee_rate must both be zero"
        )
    from stockagent.data.tw_futures_portfolio_daily import (
        TAIFEX_FUTURES_PORTFOLIO_MAX_SAFE_LOOKBACK,
    )

    if int(lookback) > int(TAIFEX_FUTURES_PORTFOLIO_MAX_SAFE_LOOKBACK):
        raise ValueError(
            f"{mode_label} fixed-slot data supports lookback <= "
            f"{TAIFEX_FUTURES_PORTFOLIO_MAX_SAFE_LOOKBACK}; got {lookback}. "
            "A longer lookback requires a new slot-capacity/cooldown contract."
        )


def _validate_tw_stock_context_futures_portfolio_mode_contract(
    *,
    execution_mode: str,
    model_name: object,
    train_symbol_compaction: object,
    model_portfolio_output_mode: object,
    futures_denomination_aware_output: object,
    futures_denomination_hard_projection: object,
    futures_current_open_feature: object,
    data_futures_current_open_feature: object,
    denomination_context_basis: str,
    carry_valuation_max_abs_simple_return: object,
    expiry_settlement_valuation: object,
    final_settlement_path: object,
    day_trade_open_feature: object,
    feature_shift_next_session: object,
    feature_exclude: object,
    integer_contracts: object,
    futures_portfolio_training_surrogate_only: object,
    futures_portfolio_recoverable_backward: object,
    futures_portfolio_optimizer_step_per_trajectory: object,
    loss_type: object,
    trading_portfolio_activation: object,
    loss_portfolio_activation: object,
    return_rank_ic_weight: object,
    direction_weight: object,
    volatility_regime_weight: object,
    concentration_weight: object,
) -> None:
    if execution_mode != "tw_stock_context_futures_portfolio":
        return
    financial_futures = _normalized_contract_name(model_name) == "financial_transformer"
    if financial_futures and (
        (bool(day_trade_open_feature)
         and DAY_TRADE_OPEN_GAP_FEATURE not in tuple(feature_shift_next_session))
        or bool(futures_current_open_feature)
        or (bool(futures_denomination_aware_output)
            and denomination_context_basis != "prior_settlement")
        or futures_denomination_hard_projection is not False
    ):
        raise ValueError("financial futures require prior-session features and executor-only denomination rounding")
    if not financial_futures and _normalized_contract_name(model_name) not in (
        _TW_STOCK_CONTEXT_ALL_FUTURES_MODEL_NAMES
    ):
        raise ValueError(
            "tw_stock_context_futures_portfolio requires "
            "training.model_name='cross_sectional_all_futures'"
        )
    if bool(train_symbol_compaction):
        raise ValueError(
            "tw_stock_context_futures_portfolio requires "
            "training.train_symbol_compaction=false; the input stock axis and "
            "fixed futures action axis have different identities"
        )
    allowed_outputs = {"score_entmax_log_cash", "projection_l1"} if financial_futures else {"projection_l1"}
    if normalize_portfolio_output_mode(str(model_portfolio_output_mode)) not in allowed_outputs:
        raise ValueError(
            "tw_stock_context_futures_portfolio received an unsupported portfolio output"
        )
    if bool(integer_contracts):
        if not financial_futures and not bool(futures_denomination_aware_output):
            raise ValueError(
                "integer tw_stock_context_futures_portfolio requires "
                "futures_denomination_aware_output=true"
            )
        if bool(futures_portfolio_training_surrogate_only):
            raise ValueError(
                "integer denomination-aware all-futures training requires the "
                "exact integer account in forward; "
                "futures_portfolio_training_surrogate_only must be false"
            )
        if bool(futures_portfolio_recoverable_backward) and bool(
            futures_portfolio_training_surrogate_only
        ):
            raise ValueError(
                "futures_portfolio_recoverable_backward requires the exact "
                "integer forward account"
            )
    elif bool(futures_denomination_aware_output):
        raise ValueError(
            "futures_denomination_aware_output requires integer all-futures "
            "execution metadata"
        )
    elif bool(futures_portfolio_recoverable_backward):
        raise ValueError(
            "futures_portfolio_recoverable_backward requires integer "
            "all-futures execution metadata"
        )
    if futures_denomination_hard_projection is not None and bool(
        futures_denomination_hard_projection
    ) and not bool(
        futures_denomination_aware_output
    ):
        raise ValueError(
            "futures_denomination_hard_projection requires "
            "futures_denomination_aware_output=true"
        )
    if bool(futures_portfolio_optimizer_step_per_trajectory):
        if not bool(integer_contracts):
            raise ValueError(
                "futures_portfolio_optimizer_step_per_trajectory requires "
                "exact integer all-futures execution"
            )
        objective = str(loss_type).strip().lower().replace("-", "_")
        if objective not in {
            "log_utility",
            "log_util",
            "kelly",
            "growth",
            "mean_log_return",
            *_FUTURES_DATED_ADJOINTS,
        }:
            raise ValueError(
                "futures_portfolio_optimizer_step_per_trajectory requires the "
                "exact log utility or Unit MGDA"
            )
    if bool(futures_current_open_feature) != bool(
        data_futures_current_open_feature
    ):
        raise ValueError(
            "tw_stock_context_futures_portfolio current OPEN data/model flags "
            "must match"
        )
    if bool(futures_current_open_feature):
        if not bool(integer_contracts):
            raise ValueError(
                "current futures OPEN feature requires integer all-futures "
                "execution metadata"
            )
        if float(carry_valuation_max_abs_simple_return) < 0.0:
            raise ValueError(
                "tw_futures_carry_valuation_max_abs_simple_return cannot be negative"
            )
        shifted_patterns = tuple(str(value) for value in feature_shift_next_session)
        excluded_patterns = tuple(str(value) for value in feature_exclude)
        open_gap_shifted = DAY_TRADE_OPEN_GAP_FEATURE in shifted_patterns
        open_gap_excluded = any(
            fnmatch.fnmatchcase(DAY_TRADE_OPEN_GAP_FEATURE, pattern)
            for pattern in excluded_patterns
        )
        if not bool(day_trade_open_feature) or open_gap_excluded or not open_gap_shifted:
            raise ValueError(
                "08:45 current futures OPEN mode must preserve the cash-stock "
                "OPEN-gap feature but expose it only tomorrow: require "
                "data.day_trade_open_feature=true, do not exclude "
                "next_session_open_gap_logret, and include it in "
                "data.feature_shift_next_session"
            )
    elif float(carry_valuation_max_abs_simple_return) > 0.0:
        raise ValueError(
            "tw_futures_carry_valuation_max_abs_simple_return is defined only "
            "for the 08:45 current futures OPEN contract"
        )
    if bool(expiry_settlement_valuation) and not bool(integer_contracts):
        raise ValueError(
            "tw_futures_expiry_settlement_valuation requires exact integer "
            "all-futures execution metadata"
        )
    if bool(expiry_settlement_valuation) and not str(
        final_settlement_path or ""
    ).strip():
        raise ValueError(
            "tw_futures_expiry_settlement_valuation requires "
            "trading.tw_futures_portfolio_final_settlement_path"
        )
    activations = {
        "trading.portfolio_activation": normalize_portfolio_activation(
            str(trading_portfolio_activation)
        ),
        "training.loss_portfolio_activation": normalize_portfolio_activation(
            str(loss_portfolio_activation)
        ),
    }
    invalid = [name for name, value in activations.items() if value != "pre_normalized"]
    if invalid:
        raise ValueError(
            "tw_stock_context_futures_portfolio model already emits projection-L1 "
            "actions; " + ", ".join(invalid) + " must be 'pre_normalized'"
        )
    unsupported = {
        "return_rank_ic_weight": float(return_rank_ic_weight),
        "direction_weight": float(direction_weight),
        "volatility_regime_weight": float(volatility_regime_weight),
        "concentration_weight": float(concentration_weight),
    }
    enabled = [name for name, value in unsupported.items() if value != 0.0]
    if enabled:
        raise ValueError(
            "tw_stock_context_futures_portfolio does not define these "
            "futures-action auxiliary targets: " + ", ".join(enabled)
        )


def _validate_tw_stock_futures_day_trade_mode_contract(
    *,
    execution_mode: str,
    frequency: object,
    loss_type: object,
    max_turnover_ratio: object,
    max_volume_participation: object,
    volume_participation_equity: object,
    buy_fee_rate: object,
    sell_fee_rate: object,
    fixed_fee_per_side_twd: object,
    initial_capital: object,
    entry_0900_source: object,
    entry_0900_data_path: object,
    day_trade_open_feature: object,
    long_only: object,
    model_portfolio_output_mode: object,
    center_long_short_logits: object,
    projection_l1_scale_by_active_count: object,
    trading_portfolio_activation: object,
    loss_portfolio_activation: object,
) -> None:
    modes = {
        "tw_stock_futures_day_trade",
        "tw_stock_futures_day_trade_0900",
        "tw_stock_futures_day_trade_0900_integer",
        "tw_stock_futures_day_trade_0845_minute",
    }
    if execution_mode not in modes:
        return
    label = execution_mode
    if _normalized_contract_name(frequency) not in {"daily", "day", "1d"}:
        raise ValueError(
            f"{label} requires trading.frequency='daily'"
        )
    if _normalized_contract_name(loss_type) not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            f"{label} supports only canonical log utility"
        )
    if float(max_turnover_ratio) != 0.0:
        raise ValueError(
            f"{label} requires max_turnover_ratio=0; every "
            "executed position is independently closed in the same session"
        )
    participation = float(max_volume_participation)
    if not math.isfinite(participation) or not (0.0 < participation <= 1.0):
        raise ValueError(
            f"{label} requires 0 < "
            "max_volume_participation <= 1 using prior-contract volume"
        )
    equity = float(volume_participation_equity)
    capital = float(initial_capital)
    if not math.isfinite(equity) or equity <= 0.0:
        raise ValueError(
            f"{label} volume_participation_equity must be positive"
        )
    if not math.isfinite(capital) or capital <= 0.0:
        raise ValueError(
            f"{label} initial capital must be positive"
        )
    if abs(equity - capital) > max(1.0e-6, 1.0e-12 * capital):
        raise ValueError(
            f"{label} requires volume_participation_equity "
            "to equal tw_stock_futures_day_trade_initial_capital"
        )
    if float(buy_fee_rate) != 0.0 or float(sell_fee_rate) != 0.0:
        raise ValueError(
            f"{label} embeds fixed per-contract commission "
            "and statutory tax; buy_fee_rate and sell_fee_rate must be zero"
        )
    fee = float(fixed_fee_per_side_twd)
    if not math.isfinite(fee) or fee < 0.0:
        raise ValueError(
            f"{label} fixed fee must be finite and non-negative"
        )
    minute_execution = execution_mode == "tw_stock_futures_day_trade_0845_minute"
    integer_contracts = minute_execution or execution_mode == "tw_stock_futures_day_trade_0900_integer"
    if minute_execution and bool(day_trade_open_feature):
        raise ValueError("08:45 futures decisions cannot observe the 09:00 cash-stock open")
    if integer_contracts and abs(fee - 40.0) > 1.0e-9:
        raise ValueError(
            f"{label} requires the declared "
            "network-order fee of exactly TWD 40 per contract per side"
        )
    if not minute_execution and execution_mode not in {
        "tw_stock_futures_day_trade_0900",
        "tw_stock_futures_day_trade_0900_integer",
    }:
        return
    entry_source = _normalized_contract_name(entry_0900_source)
    valid_entry_sources = {
        "daily_session_open_proxy",
        "post_0900_trade_sidecar",
    }
    if not minute_execution and entry_source not in valid_entry_sources:
        raise ValueError(
            f"{label} requires "
            "tw_stock_futures_day_trade_0900_entry_source to be one of: "
            + ", ".join(sorted(valid_entry_sources))
        )
    if (
        not minute_execution and entry_source == "post_0900_trade_sidecar"
        and not str(entry_0900_data_path or "").strip()
    ):
        raise ValueError(
            "tw_stock_futures_day_trade_0900 with post_0900_trade_sidecar "
            "requires a receipt-backed tw_stock_futures_day_trade_0900_data_path"
        )
    if integer_contracts and not minute_execution and entry_source != "daily_session_open_proxy":
        raise ValueError(
            "tw_stock_futures_day_trade_0900_integer requires "
            "entry_source='daily_session_open_proxy' until the receipt-backed "
            "sidecar contains both standard and mini candidates"
        )
    if not minute_execution and not bool(day_trade_open_feature):
        raise ValueError(
            f"{label} requires day_trade_open_feature=true"
        )
    if bool(long_only):
        raise ValueError(
            f"{label} baseline requires long_only=false"
        )
    if _normalized_contract_name(model_portfolio_output_mode) != "projection_l1":
        raise ValueError(
            f"{label} requires portfolio_output_mode="
            "'projection_l1'"
        )
    if bool(center_long_short_logits):
        raise ValueError(
            f"{label} must not de-mean logits; the model "
            "must be able to express a zero-risk cash decision"
        )
    if not bool(projection_l1_scale_by_active_count):
        raise ValueError(
            f"{label} requires "
            "projection_l1_scale_by_active_count=true so a large universe does "
            "not mechanically pin every row to full gross exposure"
        )
    invalid_activations = [
        name
        for name, value in (
            ("trading.portfolio_activation", trading_portfolio_activation),
            ("training.loss_portfolio_activation", loss_portfolio_activation),
        )
        if _normalized_contract_name(value) != "pre_normalized"
    ]
    if invalid_activations:
        raise ValueError(
            f"{label} model already emits an L1-ball "
            "portfolio; " + ", ".join(invalid_activations) + " must be pre_normalized"
        )


def _validate_tw_index_derivatives_day_mode_contract(
    *,
    execution_mode: str,
    model_name: object,
    loss_type: object,
    long_only: object,
    train_symbol_compaction: object,
    return_rank_ic_weight: object,
    direction_weight: object,
    volatility_regime_weight: object,
    concentration_weight: object,
    explain_after_each_fold: object,
) -> None:
    if execution_mode != "tw_index_derivatives_day":
        return
    if (
        _normalized_contract_name(model_name)
        not in _TW_INDEX_DERIVATIVES_DAY_MODEL_NAMES
    ):
        raise ValueError(
            "tw_index_derivatives_day requires "
            "training.model_name='cross_sectional_index_derivatives_day'"
        )
    if _normalized_contract_name(loss_type) not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            "tw_index_derivatives_day supports only canonical log-utility objectives"
        )
    if bool(long_only):
        raise ValueError(
            "tw_index_derivatives_day requires trading.long_only=false: futures "
            "are signed while all option sleeves remain structurally long-only"
        )
    if _normalized_contract_name(train_symbol_compaction) != "none":
        raise ValueError(
            "tw_index_derivatives_day requires train_symbol_compaction='none' "
            "so the all-stock signal encoder retains its fixed universe"
        )
    unsupported = {
        "return_rank_ic_weight": float(return_rank_ic_weight),
        "direction_weight": float(direction_weight),
        "volatility_regime_weight": float(volatility_regime_weight),
        "concentration_weight": float(concentration_weight),
    }
    enabled = [name for name, value in unsupported.items() if value != 0.0]
    if enabled:
        raise ValueError(
            "tw_index_derivatives_day has no unbiased stock-level target; set "
            "auxiliary stock losses to zero: " + ", ".join(enabled)
        )
    if bool(explain_after_each_fold):
        raise ValueError(
            "tw_index_derivatives_day does not yet publish full-chain-labelled "
            "per-fold explainability; set explain_after_each_fold=false"
        )


def _validate_tw_index_derivatives_tick_mode_contract(
    *,
    execution_mode: str,
    frequency: object,
    model_name: object,
    loss_type: object,
    long_only: object,
    session: object,
    execution_price_source: object,
    return_rank_ic_weight: object,
    direction_weight: object,
    volatility_regime_weight: object,
    concentration_weight: object,
) -> None:
    """Fail closed before daily or direct-option semantics enter tick training."""

    tick_modes = {"tw_index_derivatives_tick", *_TW_OPTION_TICK_EXECUTION_MODES}
    if execution_mode not in tick_modes:
        return
    if _normalized_contract_name(frequency) not in {"tick", "ticks", "transaction"}:
        raise ValueError(
            "trading.execution_mode='tw_index_derivatives_tick' requires "
            "trading.frequency='tick'"
        )
    normalized_model = _normalized_contract_name(model_name)
    if execution_mode == "tw_index_derivatives_tick":
        if normalized_model not in _TW_INDEX_FUTURES_MODEL_NAMES:
            raise ValueError(
                "tw_index_derivatives_tick requires "
                "training.model_name='cross_sectional_index_futures'"
            )
        if bool(long_only):
            raise ValueError(
                "tw_index_derivatives_tick models one signed TX exposure and "
                "requires trading.long_only=false"
            )
    else:
        if normalized_model not in _TW_OPTION_TICK_MODEL_NAMES:
            raise ValueError(
                f"{execution_mode} requires "
                "training.model_name='transformer_base_portfolio'"
            )
        expected_long_only = execution_mode == "tw_index_options_tick_long"
        if bool(long_only) != expected_long_only:
            raise ValueError(
                f"{execution_mode} requires trading.long_only="
                f"{str(expected_long_only).lower()}"
            )
    if _normalized_contract_name(loss_type) not in _TW_PHASE_RETURN_OBJECTIVES:
        raise ValueError(
            "tw_index_derivatives_tick supports only the canonical path-dependent "
            "log-utility objective"
        )
    if _normalized_contract_name(session) != "day":
        raise ValueError(
            "tw_index_derivatives_tick v1 supports only the TAIFEX day session"
        )
    if _normalized_contract_name(execution_price_source) != "shioaji_bidask":
        raise ValueError(
            f"{execution_mode} requires captured Shioaji BidAsk execution; "
            "trade-price fallback is not permitted"
        )
    unsupported = {
        "return_rank_ic_weight": float(return_rank_ic_weight),
        "direction_weight": float(direction_weight),
        "volatility_regime_weight": float(volatility_regime_weight),
        "concentration_weight": float(concentration_weight),
    }
    enabled = [name for name, value in unsupported.items() if value != 0.0]
    if enabled:
        raise ValueError(
            f"{execution_mode} requires "
            "stock-level auxiliary loss weights to be zero: " + ", ".join(enabled)
        )


class _UniqueKeySafeLoader(getattr(yaml, "CSafeLoader", yaml.SafeLoader)):
    """Safe YAML loader that rejects ambiguous duplicate mapping keys."""


def _construct_unique_mapping(
    loader: _UniqueKeySafeLoader,
    node: yaml.MappingNode,
    deep: bool = False,
) -> dict[Any, Any]:
    loader.flatten_mapping(node)
    mapping: dict[Any, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        try:
            duplicate = key in mapping
        except TypeError as exc:
            raise ValueError(
                f"Unhashable YAML mapping key at {key_node.start_mark}"
            ) from exc
        if duplicate:
            raise ValueError(f"Duplicate YAML key {key!r} at {key_node.start_mark}")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeySafeLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_unique_mapping,
)

_REMOVED_CONFIG_KEY_GUIDANCE = {
    "environment.target_vram_fraction": "use training.target_vram_fraction",
    "environment.conda_env": "select the runtime with scripts/runtime_env.sh, FINTECH_ENV_PATH, or PYTHON_BIN",
    "data.universe_mode": "the universe is derived from parquet files plus daily alive/tradable masks",
    "data.use_rapids": "use data.panel_backend (auto, polars_lazy, polars_streaming, or pyarrow)",
    "data.benchmark_required": "set data.benchmark_name to the required benchmark symbol",
    "data.benchmark_source": "set data.benchmark_name to the benchmark symbol",
    "trading.use_all_tradable_symbols": "use data.tradable_mode",
    "evaluation.primary_baseline": "use data.benchmark_name",
    "training.target": "use training.loss_type for the optimization objective",
    "training.batch_mode": "the canonical windowed tensor pipeline is selected automatically",
    "training.materialize_window_tensors": "the persistent materialized-window executor was removed; neural training always starts from lazy WindowedSplitTensors",
    "training.fused_log_utility_loss": "the fused shortcut was removed; use the canonical risk_aware_loss with optional training.compile_loss",
    "training.top_k": "use an active model's position-selection field when that model supports one",
    "training.prefer_fp16": "use environment.amp_dtype (bf16 is the baseline)",
    "training.data_parallel_device_ids": "launch distributed_data_parallel with torchrun and select devices via CUDA_VISIBLE_DEVICES",
    "training.data_parallel_output_device": "DataParallel was removed; distributed ranks select their own local device",
    "training.data_parallel_disable_panel_forward": "DataParallel was removed; the canonical DDP windowed path selects panel forward automatically",
    "training.data_parallel_compile_model": "use training.enable_torch_compile on the canonical single-device or DDP path",
    "training.data_parallel_threaded_replicas": "DataParallel was removed; use distributed_data_parallel",
    "training.save_daily_weights_csv": "use training.save_daily_weights_table",
    "training.save_integer_share_daily_weights_csv": "use training.save_integer_share_daily_weights_table",
    "training.save_integer_share_holdings_csv": "use training.save_integer_share_holdings_table",
    "training.cross_sectional_temporal_portfolio_model.stock_embedding_dim": "use d_model",
    "training.cross_sectional_temporal_portfolio_model.stock_hidden_dim": "use scorer_hidden",
    "training.cross_sectional_temporal_portfolio_model.stock_n_blocks": "use scorer_blocks",
    "training.cross_sectional_temporal_portfolio_model.cross_hidden_dim": "use d_model",
    "training.cross_sectional_temporal_portfolio_model.cross_heads": "use heads",
    "training.cross_sectional_temporal_portfolio_model.cross_layers": "use layers",
    "training.cross_sectional_temporal_portfolio_model.candidate_top_m": "use candidate_k",
    "training.cross_sectional_temporal_portfolio_model.portfolio_top_k": "use trade_k",
    "training.cross_sectional_temporal_portfolio_model.temporal_hidden_dim": "the model uses flattened lookback inputs and has no separate temporal branch",
    "training.cross_sectional_temporal_portfolio_model.temporal_blocks": "the model uses flattened lookback inputs and has no separate temporal branch",
    "training.cross_sectional_temporal_portfolio_model.temporal_kernel_size": "the model uses flattened lookback inputs and has no separate temporal branch",
}


def _is_strict_bool_annotation(annotation: Any) -> bool:
    if annotation is bool:
        return True
    args = set(get_args(annotation))
    return bool in args and args.issubset({bool, type(None)})


@lru_cache(maxsize=128)
def _strict_bool_config_fields(dataclass_type: type[Any]) -> tuple[str, ...]:
    """Compile static schema once; validate current YAML values on every load."""
    return tuple(key for key, annotation in get_type_hints(dataclass_type).items()
                 if _is_strict_bool_annotation(annotation))


def _validate_config_bool_values(
    payload: dict[str, Any],
    dataclass_type: type[Any],
    *,
    section: str,
) -> None:
    invalid: list[str] = []
    for key in _strict_bool_config_fields(dataclass_type):
        if key not in payload or payload[key] is None:
            continue
        value = payload[key]
        if type(value) is not bool:
            full_key = f"{section}.{key}" if section else key
            invalid.append(f"{full_key}={value!r} ({type(value).__name__})")
    if invalid:
        raise ValueError(
            "Boolean config values must use YAML true/false, not strings or numbers: "
            + ", ".join(invalid)
        )


def _validate_config_keys(
    payload: dict[str, Any],
    dataclass_type: type[Any],
    *,
    section: str,
) -> None:
    allowed = {item.name for item in fields(dataclass_type)}
    unknown = sorted(set(payload).difference(allowed))
    if unknown:
        details: list[str] = []
        for key in unknown:
            full_key = f"{section}.{key}" if section else key
            guidance = _REMOVED_CONFIG_KEY_GUIDANCE.get(full_key)
            details.append(f"{full_key} ({guidance})" if guidance else full_key)
        raise ValueError("Unknown or removed config key(s): " + ", ".join(details))
    _validate_config_bool_values(payload, dataclass_type, section=section)


def _dataclass_default_values(dataclass_type: type[Any]) -> dict[str, Any]:
    """Return independent defaults, representing nested dataclasses as mappings."""
    defaults: dict[str, Any] = {}
    for item in fields(dataclass_type):
        if item.default is not MISSING:
            value = deepcopy(item.default)
        elif item.default_factory is not MISSING:
            value = item.default_factory()
        else:
            continue
        defaults[item.name] = asdict(value) if is_dataclass(value) else deepcopy(value)
    return defaults


def _set_dataclass_defaults(
    payload: dict[str, Any],
    dataclass_type: type[Any],
    *,
    exclude: set[str] | None = None,
) -> None:
    excluded = exclude or set()
    for key, value in _dataclass_default_values(dataclass_type).items():
        if key not in excluded:
            payload.setdefault(key, value)


def _set_legacy_alias_defaults(
    payload: dict[str, Any], aliases: dict[str, Any]
) -> None:
    """Apply only explicitly supplied legacy values before canonical defaults."""
    for key, value in aliases.items():
        if value is not MISSING:
            payload.setdefault(key, value)


def _deep_merge_config(base: Any, override: Any) -> Any:
    if isinstance(base, dict) and isinstance(override, dict):
        merged = dict(base)
        # The enabled temporal-basis families and their per-family component
        # limits form one semantic value.  Keeping limits inherited from a
        # family that a child config disabled produces an internally invalid
        # model contract.  A family-set override therefore starts a fresh
        # limit map; callers may either provide the new map or intentionally
        # fall back to the shared temporal_basis_components count.
        if "temporal_basis_families" in override:
            merged["temporal_basis_components_by_family"] = {}
            merged["temporal_basis_disabled_families"] = []
        for key, value in override.items():
            merged[key] = (
                _deep_merge_config(merged[key], value) if key in merged else value
            )
        return merged
    return override


def _normalize_base_config_refs(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (str, Path)):
        return [str(value)]
    if isinstance(value, (list, tuple)):
        return [str(item) for item in value if str(item).strip()]
    raise ValueError(
        "config inheritance keys must be a path string or a list of path strings"
    )


def _config_source_identity(path: Path) -> tuple[int, ...]:
    stat = path.stat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def _load_raw_config(
    path: str | Path, stack: tuple[Path, ...] = (), *,
    source_signatures: dict[Path, tuple[int, ...]] | None = None,
) -> dict[str, Any]:
    config_path = Path(path).expanduser()
    if not config_path.is_absolute():
        config_path = config_path.resolve()
    if config_path in stack:
        cycle = " -> ".join(str(item) for item in (*stack, config_path))
        raise ValueError(f"Config inheritance cycle detected: {cycle}")
    signature = _config_source_identity(config_path) if source_signatures is not None else None
    with config_path.open("r", encoding="utf-8") as handle:
        raw = yaml.load(handle, Loader=_UniqueKeySafeLoader) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"Config file must contain a YAML mapping: {config_path}")

    base_refs: list[str] = []
    for key in _CONFIG_INHERITANCE_KEYS:
        base_refs.extend(_normalize_base_config_refs(raw.pop(key, None)))
    merged: dict[str, Any] = {}
    next_stack = (*stack, config_path)
    for ref in base_refs:
        base_path = Path(ref).expanduser()
        if not base_path.is_absolute():
            base_path = config_path.parent / base_path
        base = (
            _load_raw_config(base_path, next_stack)
            if source_signatures is None
            else _load_raw_config(base_path, next_stack, source_signatures=source_signatures)
        )
        merged = _deep_merge_config(merged, base)
    if source_signatures is not None:
        if _config_source_identity(config_path) != signature or (
            config_path in source_signatures and source_signatures[config_path] != signature
        ):
            raise ValueError(f"Config source changed during load: {config_path}")
        source_signatures[config_path] = signature
    return _deep_merge_config(merged, raw) if base_refs else raw


def _normalize_string_list(value: Any, *, field_name: str) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw_items = value.split(",")
    elif isinstance(value, (list, tuple, set)):
        raw_items = value
    else:
        raise ValueError(
            f"{field_name} must be a list or comma-separated string, got {type(value).__name__}"
        )

    items: list[str] = []
    for item in raw_items:
        text = str(item).strip()
        if not text or text.startswith("#"):
            continue
        items.append(text)
    return items


def _normalize_causal_feature_compression(
    model_config: dict[str, Any], *, section: str
) -> None:
    method = str(model_config["causal_feature_compression"]).strip().lower()
    if method not in {"none", "signed_log1p", "asinh"}:
        raise ValueError(
            f"{section}.causal_feature_compression must be "
            "none, signed_log1p, or asinh"
        )
    patterns = _normalize_string_list(
        model_config["causal_feature_compression_patterns"],
        field_name=f"{section}.causal_feature_compression_patterns",
    )
    if method != "none" and (
        not model_config["causal_feature_rms_normalization"] or not patterns
    ):
        raise ValueError(
            f"{section} feature compression requires train-only RMS and feature patterns"
        )
    if method == "none" and patterns:
        raise ValueError(
            f"{section} feature compression patterns require an enabled method"
        )
    model_config["causal_feature_compression"] = method
    model_config["causal_feature_compression_patterns"] = patterns


def _normalize_temporal_basis_component_map(
    value: Any,
    *,
    field_name: str,
) -> dict[str, int]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValueError(f"{field_name} must be a mapping of family to count")
    normalized: dict[str, int] = {}
    for raw_family, raw_count in value.items():
        family = str(raw_family).strip().lower().replace("-", "_")
        if not family:
            raise ValueError(f"{field_name} contains an empty family name")
        count = int(raw_count)
        if count < 1:
            raise ValueError(f"{field_name}.{family} must be positive")
        normalized[family] = count
    return normalized


def _normalize_optional_positive_int(value: Any, *, field_name: str) -> int | None:
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in {"", "0", "auto", "none", "off", "false"}:
        return None
    resolved = int(value)
    if resolved < 1:
        raise ValueError(f"{field_name} must be >= 1, got {resolved}")
    return resolved


@dataclass(slots=True)
class RunnerConfig:
    output_dir: str = "artifacts"
    require_cuda: bool = True
    mode: str = "train"
    resume: bool = True
    post_train_infer: bool = True
    start_fold: int | None = None
    # Run each selected walk-forward fold through a fresh train.py process.
    # This is an execution-isolation switch only; every child still uses the
    # canonical run_training implementation and the same output/checkpoints.
    isolate_train_folds: bool = False


@dataclass(slots=True)
class EnvironmentConfig:
    device: str
    use_tensor_cores: bool
    amp_dtype: str
    cudnn_benchmark: bool = True
    deterministic_algorithms: bool = False
    cpu_threads: int | None = None
    torch_compile_threads: int | None = None


@dataclass(slots=True)
class DataConfig:
    parquet_root: str
    benchmark_name: str
    # Opt-in, checkpoint-affecting execution-universe boundary. The traded
    # instruments and valuation rows must remain on this venue even when an
    # explicitly registered public information scope is enabled below.
    crypto_exchange_scope: str = ""
    # ``venue_only`` admits only the execution venue's own information.
    # ``historical_public_pit`` additionally admits the registered, explicit
    # cross-venue/FRED/SEC columns whose publication clocks are historically
    # reproducible. Prospective snapshots remain unavailable to old dates.
    crypto_information_scope: str = "venue_only"
    # Inclusive lower bound for the model panel.  Source archives may retain
    # older rows for provenance even when that interval cannot support an
    # unbiased training universe.
    panel_start_date: str | None = None
    security_filter: str = "none"
    usd_only_trading_pairs: bool = False
    tradable_mode: str = "tradable"
    trading_volume_policy: str = "auto"
    panel_backend: str = "auto"
    panel_load_workers: int = 4
    # Node-local, reproducible cache location.  When empty, retain the legacy
    # behavior of placing panel_cache_v2 below parquet_root.
    panel_cache_root: str = ""
    # Model-only, immutable shared/individual feature blocks. Ordinary price,
    # eligibility and execution caches retain their canonical owners.
    factorized_feature_manifest: str = ""
    # Lossless transport only: the compiled model still sees the complete
    # contiguous Float32 feature tensor, with every original value/column.
    factorized_transfer_mode: str = "dense_cpu"
    # Node-local decoded FP32 LRU budget, per DDP rank. None retains the
    # immutable manifest's budget; changing this does not alter observations.
    factorized_host_cache_bytes: int | None = None
    live_tail_panel_rows: int = 0
    # Product-neutral point-in-time feature table.  It uses the same canonical
    # panel join as TW public data, but cannot carry Taiwan execution rules.
    use_external_features: bool = False
    external_feature_path: str = ""
    external_market_symbol: str = "__MARKET__"
    use_tw_public_features: bool = False
    use_tw_public_rules: bool = False
    tw_public_feature_path: str = (
        "data_tw_public/features/tw_public_stock_daily.parquet"
    )
    # Physical FIFO may need the canonical public archive when model inputs
    # come from a separate research-only feature table.
    day_trade_physical_public_feature_path: str | None = None
    # Infer-only localization of the executor's current receipt-verified
    # archive. Keep the immutable training path above in the checkpoint ABI.
    # Never use this override for training/resume or as a model feature.
    day_trade_inference_public_feature_path: str | None = None
    tw_public_market_symbol: str = "__MARKET__"
    feature_include: list[str] = field(default_factory=list)
    feature_exclude: list[str] = field(default_factory=list)
    feature_zero_fill: list[str] = field(default_factory=list)
    # Opt-in availability flags distinguish observed zero from missing values.
    feature_availability_indicators: list[str] = field(default_factory=list)
    # Explicitly append the open[t]/close[t-1] execution-context feature.  It
    # is valid only for tw_day_trade and is never part of the default schema.
    day_trade_open_feature: bool = False
    # Receipt-verified 13:25 prices, appended after the immutable daily cache.
    overnight_1325_root: str | None = None
    # Completed right-labelled intraday bar used for the close-auction decision.
    # 13:25 is the legacy default; every non-default clock is checkpoint-bound.
    overnight_decision_time: str = "13:25"
    # Explicit research exception: current close is not available at 13:25.
    overnight_1325_missing_price_policy: str = "reject"
    # Research-only 08:45 all-futures clock.  The same daily TAIFEX OPEN is
    # exposed as current information and used by the execution proxy, while
    # the cash-stock panel remains complete only through session t-1.
    tw_futures_current_open_feature: bool = False
    # Must match the immutable futures release and model action layout.
    tw_futures_portfolio_slot_count: int = 1936
    # Optional causal sizing context; the executor still uses observed OPEN.
    tw_futures_denomination_context_basis: str = "current_open"
    # Exclude known zero-capacity orders from policy actions, never valuation.
    tw_futures_require_prior_capacity: bool = False
    # Optional data-integrity guard for stock/ETF futures whose physical
    # contract cannot be valued consistently across adjacent daily OPENs.
    # Zero preserves historical contracts. A positive threshold fails the
    # entire affected physical contract closed instead of clipping its return.
    tw_futures_carry_valuation_max_abs_simple_return: float = 0.0
    # When a physical TAIFEX contract reaches its own last-trading row, value
    # the mandatory close with the observed exchange settlement column rather
    # than an ordinary last-trade close. This is an executor-only label and is
    # checkpoint-incompatible with the historical close-valued carry account.
    tw_futures_expiry_settlement_valuation: bool = False
    # Features whose session-t value is not available early enough for a
    # session-t decision.  Panel construction exposes that value on the next
    # panel session while preserving the source's original dated archive.
    feature_shift_next_session: list[str] = field(default_factory=list)
    # Earliest information cutoff for TW public model inputs. This describes
    # feature availability, not an assumed executable fill price.
    tw_public_feature_cutoff: str = "regular_close"
    # Explicit research-only opt-in for using final session-t aggregates in a
    # model that approximates execution at that same close.
    allow_same_close_feature_approximation: bool = False
    # Receipt-backed, date-partitioned right-labelled one-minute research data.
    # The intraday model consumes it as training input; the daily day-trade
    # model may consume it only through the executor-label field below. It is
    # never appended to ordinary daily model features.
    minute_parquet_root: str = "data_tw_minute/research_dataset"
    # Optional executor-only minute tape for the *daily* tw_day_trade model.
    # When set, the daily loss uses the 09:01/13:20/13:24/13:30 execution
    # schedule instead of the legacy open-to-close return proxy.
    day_trade_minute_execution_root: str | None = None
    # ``scheduled_events_50pct`` preserves the legacy 17-field tape.
    # ``full_session_volume_100pct`` carries one persistent entry/exit order
    # across right-labelled minute bars and is a distinct checkpoint contract.
    day_trade_minute_execution_policy: str = (
        DAY_TRADE_MINUTE_EXECUTION_POLICY_SCHEDULED
    )
    day_trade_minute_execution_cache_dir: str = (
        "artifacts/cache/tw_day_trade_minute_execution_v1"
    )
    # Historical daily-bar proxies are an explicit research opt-in.  A strict
    # minute experiment sets this false and therefore fails before training if
    # any requested panel row predates the first canonical minute partition.
    day_trade_minute_execution_allow_daily_proxy: bool = True
    day_trade_minute_execution_daily_proxy_price_policy: str = DAILY_PROXY_PRICE_LEGACY
    minute_require_research_ready: bool = True
    minute_verify_partition_sha256: bool = True
    # Optional immutable daily-panel cache metadata used as causal context by
    # the minute model.  A minute session D reads the ordinary day-trade
    # feature row D-1; the dedicated opening-gap channel additionally reads
    # open[D], which is already observable before the first minute decision.
    # Keeping this as [day,symbol,feature] side input avoids repeating a wide
    # daily vector on every one of the 270 minute bars.
    minute_daily_context_panel_meta: str | None = None
    # Optional walk-forward out-of-fold daily-model target weights.  When set,
    # the minute policy controls only a [0,1] exposure gate for each signed
    # daily target; direction and maximum per-name size remain owned by the
    # causal daily guide.  The adjacent manifest is mandatory and fingerprints
    # every source fold/checkpoint used to build the guide.
    minute_daily_guidance_path: str | None = None
    # Receipt-backed completed-second TX/TXO transactions.  The derived
    # dataset uses TXO chain activity as features and the first later TX trade
    # as the executable price; it never enters the daily panel builder.
    index_derivatives_tick_raw_root: str = "data_tw_index_derivatives_ticks"
    index_derivatives_tick_dataset_root: str = (
        "data_tw_index_derivatives_ticks/strategy_dataset_bidask"
    )
    index_derivatives_tick_execution_price_source: str = "shioaji_bidask"
    index_derivatives_tick_bidask_capture_root: str = (
        "data_tw_index_derivatives_ticks/shioaji_fop_captures"
    )
    index_derivatives_tick_execution_latency_ms: float = 250.0
    index_derivatives_tick_execution_max_wait_ms: float = 1_000.0
    index_derivatives_tick_max_transport_delay_ms: float = 2_000.0
    index_derivatives_tick_verify_partition_sha256: bool = True
    index_derivatives_tick_session: str = "day"
    index_derivatives_tick_decision_interval_seconds: int = 5
    index_derivatives_tick_rolling_window_seconds: int = 60
    index_derivatives_tick_warmup_seconds: int = 300
    index_derivatives_tick_atm_moneyness_fraction: float = 0.01
    index_derivatives_tick_min_train_days: int = 20
    index_derivatives_tick_val_days: int = 5
    index_derivatives_tick_test_days: int = 5


def external_panel_data_kwargs(data: DataConfig) -> dict[str, object]:
    """Resolve the one product-neutral external panel source without aliases."""

    generic = bool(data.use_external_features)
    tw_features = bool(data.use_tw_public_features)
    tw_rules = bool(data.use_tw_public_rules)
    tw_data = tw_features or tw_rules
    if generic and tw_data:
        raise ValueError(
            "generic external features and TW public data cannot be enabled together"
        )
    return {
        "external_feature_path": (
            data.external_feature_path
            if generic
            else data.tw_public_feature_path if tw_data else None
        ),
        "external_market_symbol": (
            data.external_market_symbol if generic else data.tw_public_market_symbol
        ),
        "external_include_features": generic or tw_features,
        "external_include_rules": tw_rules,
        "external_data_required": generic or tw_data,
        **({"overnight_1325_root": data.overnight_1325_root,
            "overnight_decision_time": data.overnight_decision_time,
            "overnight_1325_missing_price_policy": data.overnight_1325_missing_price_policy}
           if data.overnight_1325_root else {}),
    }


@dataclass(slots=True)
class WalkForwardConfig:
    min_train_years: int = 1
    val_years: int = 1
    require_future_test_year: bool = True
    expected_first_year: int | None = None
    require_contiguous_years: bool = False
    # Every split owns its targets from its first eligible date.  The default
    # ``panel_history`` context may read older, already-observed panel rows to
    # construct that target's causal feature window. ``split_only`` remains a
    # legacy opt-in for reproducing historical checkpoints that discarded the
    # first ``lookback - 1`` targets of every split.
    lookback_context: str = "panel_history"
    # Optional first year that owns train/validation/test targets. Older panel
    # years remain available only as lookback context when requested above.
    split_start_year: int | None = None
    # Opt-in target ownership [year first session + lookback, next year + lookback).
    # Input lookback remains panel_history and is not applied a second time.
    year_boundary_mode: str = "calendar"


@dataclass(slots=True)
class TradingConfig:
    frequency: str
    buy_fee_rate: float
    sell_fee_rate: float
    long_only: bool
    max_turnover_ratio: float = 0.0
    # Optional recurrent allocation for the daily crypto carrying account.
    # It derives a no-trade region from the actual one-way fee and the prior
    # executed portfolio instead of imposing a human-selected turnover cap.
    crypto_stateful_proximal_allocator: bool = False
    # 1.0 means the exact configured one-way fee.  Keep this explicit in the
    # configuration fingerprint even when it is not tuned.
    crypto_proximal_cost_multiplier: float = 1.0
    # Executor-only Kline-open minute after the 00:00 UTC decision cutoff.
    # 5 preserves the v6 lagged contract; 0 selects the v7 zero-latency
    # counterfactual and must be paired with matching materialized daily data.
    crypto_execution_minute_utc: int = 5
    # Explicit research assumption: dated announced reductions bypass only
    # volume capacity; side permissions, turnover, prices and fees still apply.
    # False preserves the existing v5 carrying-account contract.
    crypto_announced_exit_unlimited_volume: bool = False
    max_volume_participation: float = 0.0
    volume_participation_equity: float = 1_000_000.0
    # Reporting/post-processing multiplier only. Canonical train/eval exposure is 1.0.
    reporting_leverage: float = 1.0
    min_trade_weight: float = 0.0
    portfolio_activation: str = DEFAULT_PORTFOLIO_ACTIVATION
    # Execution accounting is selected independently from portfolio construction.
    # ``naive`` preserves the historical continuous-weight, immediate-fee path.
    execution_mode: str = "naive"
    tw_overnight_fixed_close_to_open: bool = False
    tw_commission_rate: float = 0.001425
    # Ultimate commission price after the broker rebate.  The executor still
    # charges the gross rate first and releases the earned rebate only at the
    # configured cash-payment event.
    tw_commission_discount: float = 0.2
    tw_commission_rebate_timing: str = "monthly_15th"
    tw_stock_sell_tax: float = 0.003
    tw_etf_sell_tax: float = 0.001
    tw_day_trade_stock_sell_tax: float = 0.0015
    tw_day_trade_etf_sell_tax: float = 0.001
    # Optional daily open-to-close research contract.  Closing-leg failures
    # are accounting-closed through unlimited margin conversion.  Stock
    # positions remain flat, while only the resulting net cash difference
    # enters the T+2-close claim ledger; no settlement default is modeled.
    tw_day_trade_unlimited_margin_conversion: bool = False
    # Research execution assumption for the physical FIFO minute account.
    # The ordinary 09:01/13:20/13:24 path keeps its source-derived 50%
    # capacity.  At the final 13:30 liquidation only, every remaining
    # deliverable share is filled at the official close without a capacity
    # ceiling.  This is an explicit semantic/checkpoint boundary, not an
    # observed auction-liquidity claim.
    tw_day_trade_terminal_liquidation_unlimited_capacity: bool = False
    # User-selected research stress cost, assessed on source-capacity residual
    # shorts at an official limit-up close, before any synthetic terminal fill.
    tw_day_trade_short_limit_up_penalty_rate: float = 0.0
    tw_day_trade_entry_remainder_policy: str = "first_minute_only"
    # Legacy cash-equivalent rights valuation is retained only for replay.
    # New no-subscription experiments reject an affected held position instead
    # of inventing an exercise, cash payment, or disappearance of ownership.
    tw_day_trade_subscription_right_policy: str = "reference_value_cash"
    tw_day_trade_margin_financing_ratio: float = 0.60
    tw_day_trade_margin_financing_annual_rate: float = 0.16
    tw_day_trade_margin_short_handling_fee_rate: float = 0.001
    tw_day_trade_margin_short_annual_borrow_rate: float = 0.20
    # Optional broker/account profile for exact integer evaluation.  Defaults
    # intentionally preserve pure proportional fees; e.g. a 20 TWD minimum is
    # common but not universal across brokers and order channels.
    tw_minimum_commission: float = 0.0
    tw_commission_rounding: str = "none"
    tw_tax_rounding: str = "none"
    tw_settlement_lag_sessions: int = 2
    # ``exact`` consumes receipt-verified issuer cash amounts/payment dates;
    # unsupported events still use pre-event liquidation. ``avoid`` liquidates
    # before every known action and creates no entitlement claim.
    tw_corporate_action_mode: str = "avoid"
    tw_corporate_action_claim_queue_sessions: int = 256
    tw_cash_lot_size: int = 1
    tw_day_trade_lot_size: int = 1000
    # Continuous research executor for right-labelled 1m Kbars. Decisions are
    # made after a completed bar and target deltas execute at the next bar's
    # open proxy. A later Tick/BidAsk phase can replace that price model without
    # changing the decision clock.
    tw_minute_initial_equity: float = 10_000_000.0
    tw_minute_gross_exposure: float = 0.90
    # ``None`` disables the per-name ceiling; gross exposure still bounds the
    # portfolio-wide L1 norm.
    tw_minute_max_name_weight: float | None = 0.05
    # Optional universe-size-invariant cash outside option. The risky sleeve
    # uses sigmoid(logmeanexp(stock_logits) - outside_cash_logit), so the model
    # can learn zero exposure instead of being forced fully invested each bar.
    tw_minute_outside_cash_logit: float | None = None
    # ``None`` disables the per-order notional ceiling. KBar volume capacity
    # and available cash/short inventory remain enforceable constraints.
    tw_minute_max_order_notional: float | None = 1_000_000.0
    tw_minute_slippage_bps_per_side: float = 2.0
    tw_minute_first_decision_minute: int = 1
    tw_minute_last_entry_minute: int = 268
    tw_minute_last_decision_minute: int = 269
    tw_minute_force_session_close: bool = True
    # A negative tw_cash position is a separate margin-short liability, never
    # a negative cash-share holding.  These fields are serialized as part of
    # TradingConfig and therefore participate in checkpoint compatibility.
    tw_short_initial_margin_rate: float = 0.9
    tw_short_maintenance_ratio: float = 1.3
    tw_short_lot_size: int = 1000
    tw_short_handling_fee_rate: float = 0.0
    # Broker borrow inventory is not universally available historically.  Keep
    # the realistic fail-closed capacity ceiling by default, but allow an
    # explicit counterfactual account contract that leaves eligible shorts
    # uncapped while preserving every other short-sale rule.
    tw_short_capacity_limit_enabled: bool = True
    # Daily TX/MTX/TMF E1..E6 execution. The current joint model emits 18
    # direct bounded actions; legacy checkpoints may still use one scalar
    # TAIEX exposure and the front-month basket compatibility executor.
    tw_index_futures_data_path: str = (
        "data_tw_index_futures/day_session_contracts.parquet"
    )
    tw_index_futures_all_products_context_path: str = (
        "data_tw_index_futures/all_products_day_session_front.parquet"
    )
    # Optional causal after-hours context.  TAIFEX labels the after-hours row
    # by its volume-attribution date; it ends at 05:00 and is visible at that
    # labelled date's 08:45 day-session open. ``None`` preserves the historical
    # day-session-only input contract.
    tw_index_futures_all_products_afterhours_context_path: str | None = None
    tw_index_futures_reference_product: str = "TX"
    tw_index_futures_initial_capital: float = 100_000_000.0
    tw_index_futures_max_abs_exposure: float = 1.0
    tw_index_futures_exchange_and_clearing_fee_per_side_twd: list[float] = field(
        default_factory=lambda: [20.0, 12.5, 8.0]
    )
    tw_index_futures_total_fee_per_side_twd: list[float] = field(
        default_factory=lambda: [60.0, 24.0, 16.0]
    )
    # Legacy field name; interpreted as the per-transaction statutory rate.
    tw_index_futures_sell_transaction_tax_rate: float = 0.00002
    tw_index_futures_slippage_points_per_side: list[float] = field(
        default_factory=lambda: [0.0, 0.0, 0.0]
    )
    tw_index_futures_basket_fee_penalty: float = 1.0
    # Historical and current TAIFEX stock/ETF/domestic+foreign index futures,
    # standardized as independent, lifetime-stable delivery-month/week sleeves.
    # Physical contract identity and mandatory own-close liquidation live in
    # this receipt-backed table and are never inferred from price jumps.
    tw_futures_portfolio_data_path: str = (
        "data_tw_futures/taifex_portfolio_daily_v4/continuous_daily.parquet"
    )
    # Receipt-backed official TAIFEX final settlement prices.  This path is
    # required only by the carry-to-expiry contract; the ordinary daily
    # settlement/close column is not a valid substitute for final settlement.
    tw_futures_portfolio_final_settlement_path: str | None = None
    # User/account-specific SinoPac network-order fixed commission, TWD per
    # contract per side. Product classification and notional multipliers are
    # owned by the receipt-backed futures data contract.
    tw_futures_portfolio_fee_large_twd: float = 60.0
    tw_futures_portfolio_fee_standard_twd: float = 24.0
    tw_futures_portfolio_fee_stock_twd: float = 40.0
    tw_futures_portfolio_fee_micro_twd: float = 16.0
    # Exact carrying-account opt-in.  It changes the recurrent state from
    # continuous notional weights to signed integer contract quantities and is
    # therefore checkpoint-incompatible with the legacy surrogate.
    tw_futures_portfolio_integer_contracts: bool = False
    tw_futures_portfolio_integer_initial_capital: float = 10_000_000.0
    tw_futures_portfolio_integer_fee_per_contract_per_side_twd: float = 40.0
    tw_futures_portfolio_integer_commission_contract: str | None = None
    # Explicit account policy; intraday uses receipt-backed 08:46..13:30 bars.
    tw_futures_portfolio_holding_policy: str = "carry"
    # Explicitly separates stock-decision days from receipt-backed account-only
    # events.  Disabled configurations preserve the historical checkpoint ABI.
    tw_futures_account_calendar_contract: str | None = None
    # Optional, independently reviewed processing-day notices. This only
    # supplies calendar evidence; valuations require their own admission.
    tw_futures_holiday_account_dates_source: str | None = None
    # Original C11/CB1 marks and their dated P08/PA8 definitions. Calendar
    # evidence and final cash settlements retain their independent gates.
    tw_futures_holiday_valuation_source: str | None = None
    # Research can exclude unsupported holiday exposure using proven cash
    # retirement before each excluded interval, while leaving the market axis intact.
    tw_futures_flat_holiday_scope_path: str | None = None
    tw_futures_flat_holiday_scope_sha256: str | None = None
    # Prior real stock-feature sessions only; never extend the account tape.
    tw_futures_feature_history_contract: str | None = None
    tw_futures_portfolio_minute_data_path: str | None = None
    # Opt-in carrying-account clock. None retains the historical daily OPEN ABI.
    tw_futures_portfolio_decision_time: str | None = None
    tw_futures_portfolio_entry_clock_path: str | None = None
    # Independently approved manifest for a study using available source evidence only.
    tw_futures_existing_source_clock_sha256: str | None = None
    # An order allowance only; actual post-decision prints still limit fills.
    tw_futures_portfolio_entry_capacity_policy: str = "previous_session"
    # Model reference only: observed session OPEN, else the last known real
    # trade. This source must be pinned separately from executable entries.
    tw_futures_portfolio_opening_reference_path: str | None = None
    tw_futures_portfolio_capital_basis: str = "notional"
    # Explicit comparator ABI; the historical default preserves old runs.
    tw_futures_portfolio_benchmark_mode: str = "legacy_front_holding_return"
    tw_futures_portfolio_benchmark_data_path: str | None = None
    tw_futures_portfolio_benchmark_sha256: str | None = None
    # Source-bound reporting accounts, keyed by independent fold and continuous deployment.
    tw_futures_tx_account_report_plan_path: str | None = None
    tw_futures_tx_account_report_plan_sha256: str | None = None
    tw_futures_portfolio_margin_rules_path: str | None = None
    tw_futures_portfolio_valuation_research_contract: str | None = None
    tw_futures_portfolio_broker_margin_multiplier: float = 1.0
    tw_futures_portfolio_margin_liquidation_ratio: float = 0.25
    # Full cash-stock feature universe, but only causally known nearby
    # single-stock futures may receive a target. The aligned source owns
    # physical contract selection, multiplier, prices, and statutory tax.
    tw_stock_futures_day_trade_data_path: str = (
        "data_tw_futures/taifex_portfolio_daily_v4/continuous_daily.parquet"
    )
    # The default 09:00 research baseline computes from the daily TAIFEX
    # session OPEN-to-CLOSE label.  Since the daily OPEN is 08:45, this is an
    # explicit counterfactual proxy rather than an executable 09:00 fill.
    # ``post_0900_trade_sidecar`` remains an opt-in receipt-backed alternative.
    tw_stock_futures_day_trade_0900_entry_source: str = (
        "daily_session_open_proxy"
    )
    # Used only when the entry source is ``post_0900_trade_sidecar``.
    tw_stock_futures_day_trade_0900_data_path: str = (
        "data_tw_futures/taifex_stock_futures_0900_v1/entry_0900.parquet"
    )
    tw_stock_futures_day_trade_fee_twd: float = 40.0
    tw_stock_futures_day_trade_initial_capital: float = 10_000_000.0
    tw_stock_futures_day_trade_residual_policy: str = "fail"
    tw_stock_futures_day_trade_carry_evidence_path: str | None = None
    tw_stock_futures_day_trade_corporate_action_path: str | None = None
    tw_stock_futures_day_trade_corporate_transition_path: str | None = None
    tw_stock_futures_day_trade_quarantined_carry_policy: str = 'reject'
    # Receipt-backed physical-contract minute bars; never a daily OPEN/CLOSE fallback.
    tw_stock_futures_day_trade_minute_data_path: str = (
        "data_tw_futures/taifex_stock_futures_minute_v1/minutes.parquet"
    )
    # Round observed per-minute participation capacity, never the cash budget.
    # Keep floor for reproducibility; the user-selected ceil experiment opts in.
    tw_stock_futures_day_trade_minute_capacity_rounding: str = "floor"
    # Explicit user-selected historical approximation; never applies on/after this date.
    tw_stock_futures_day_trade_daily_proxy_before: str | None = None
    tw_stock_futures_day_trade_quarantine_dates: list[str] = field(default_factory=list)
    tw_stock_futures_day_trade_quarantine_contract_days: list[dict[str, str]] = field(default_factory=list)
    tw_index_options_monthly_data_path: str = (
        "data_tw_index_options_daily/monthly_full_chain.parquet"
    )
    tw_index_options_weekly_data_path: str = (
        "data_tw_index_options_daily/weekly_full_chain.parquet"
    )
    tw_index_derivatives_day_maximum_capital_fraction: float = 0.98
    # Legacy projection_l1 experiments may add a scalar gate and option-only
    # budget. The cash_entmax15 path deliberately ignores both fields: its
    # score evidence leaves residual capital in cash without an extra head.
    tw_index_derivatives_day_use_exposure_gate: bool = False
    tw_index_derivatives_day_exposure_gate_init_logit: float = -2.0
    tw_index_derivatives_day_option_maximum_capital_fraction: float = 0.98
    # Short TXO uses the official naked single-leg initial-margin formula.
    # These are a dated current-rule snapshot, not a historical margin series.
    tw_index_derivatives_day_allow_option_short: bool = False
    tw_index_derivatives_day_option_risk_margin_a_twd: float = 187_000.0
    tw_index_derivatives_day_option_risk_margin_b_twd: float = 94_000.0
    tw_index_derivatives_day_option_risk_margin_c_twd: float = 18_800.0
    tw_index_derivatives_day_option_margin_schedule_as_of: str = "2026-08-12"
    tw_index_derivatives_day_option_margin_offsets: str = "conservative_naked"
    tw_index_derivatives_day_underlying_index_path: str = (
        "data_tw_public/twse_taiex_ohlc.parquet"
    )
    tw_index_derivatives_day_option_fixed_fee_per_contract_per_side_twd: float = 22.0
    tw_index_derivatives_day_option_transaction_tax_rate: float = 0.001
    tw_index_derivatives_day_option_slippage_points_per_side: float = 0.5
    # Completed-second TX/TXO strategies. The futures mode charges costs on a
    # signed TX exposure; both direct-option policies share the fields below.
    tw_index_derivatives_tick_fee_rate_per_side: float = 0.000045
    tw_index_derivatives_tick_slippage_points_per_side: float = 0.0
    tw_index_derivatives_tick_initial_equity: float = 1_000_000.0
    tw_index_derivatives_tick_contract_multiplier: float = 200.0
    tw_index_options_tick_initial_equity: float = 1_000_000.0
    tw_index_options_tick_maximum_capital_fraction: float = 0.80
    tw_index_options_tick_contract_multiplier: float = 50.0
    # Current original-margin A/B inputs are explicit because TAIFEX may revise
    # them. Historical experiments must pin the values applicable to the data.
    tw_index_options_tick_risk_margin_a_twd: float = 187_000.0
    tw_index_options_tick_risk_margin_b_twd: float = 94_000.0
    tw_index_options_tick_fixed_fee_per_contract_per_side_twd: float = 20.0
    tw_index_options_tick_transaction_tax_rate: float = 0.001
    tw_index_options_tick_slippage_points_per_side: float = 0.5


@dataclass(slots=True)
class MLPModelConfig:
    hidden_dim: int = 128
    hidden_layers: int = 2
    embedding_dim: int = 64
    dropout: float = 0.1


@dataclass(slots=True)
class FTTransformerModelConfig:
    d_token: int = 64
    n_layers: int = 2
    n_heads: int = 4
    ffn_dim: int = 256
    dropout: float = 0.1
    use_cls_token: bool = True


@dataclass(slots=True)
class TabularResNetModelConfig:
    embedding_dim: int = 64
    hidden_dim: int = 128
    n_blocks: int = 4
    dropout: float = 0.1


@dataclass(slots=True)
class TemporalTabularResNetModelConfig:
    temporal_hidden_dim: int = 64
    temporal_layers: int = 1
    temporal_dropout: float = 0.1
    embedding_dim: int = 64
    hidden_dim: int = 128
    n_blocks: int = 4
    dropout: float = 0.1


@dataclass(slots=True)
class TCNHybridTabularResNetModelConfig:
    embedding_dim: int = 64
    encoder_hidden_dim: int = 128
    encoder_blocks: int = 2
    tcn_blocks: int = 3
    tcn_kernel_size: int = 3
    dropout: float = 0.1


@dataclass(slots=True)
class MultiStockTCNModelConfig:
    hidden_channels: int = 64
    embedding_dim: int = 64
    tcn_blocks: int = 4
    tcn_kernel_size: int = 3
    head_hidden_dim: int = 64
    head_layers: int = 1
    dropout: float = 0.1
    tcn_conv_mode: str = "separable"
    conv_layers_per_block: int = 1
    norm_type: str = "none"
    sanitize_inputs: bool = False


@dataclass(slots=True)
class EfficientTCNTabularSetPortfolioModelConfig:
    temporal_enabled: bool = True
    temporal_dim: int = 16
    temporal_hidden_channels: int = 32
    temporal_dilations: list[int] = field(default_factory=lambda: [1, 2])
    temporal_kernel_size: int = 3
    tabular_dim: int = 64
    tabular_hidden_dim: int = 128
    tabular_blocks: int = 2
    model_dim: int = 64
    set_enabled: bool = True
    num_inducing_points: int = 16
    num_heads: int = 4
    ffn_mult: int = 2
    head_hidden_dim: int = 64
    head_layers: int = 1
    dropout: float = 0.1
    residual_scale: float = 0.5
    default_temperature: float = 1.0
    portfolio_mode: str = "auto"
    return_aux: bool = True


@dataclass(slots=True)
class LatentFactorMarketTokenPortfolioModelConfig:
    temporal_enabled: bool = True
    temporal_dim: int = 16
    temporal_hidden_channels: int = 32
    temporal_dilations: list[int] = field(default_factory=lambda: [1, 2])
    temporal_kernel_size: int = 3
    tabular_dim: int = 64
    tabular_hidden_dim: int = 128
    tabular_blocks: int = 2
    stock_embedding_dim: int = 64
    num_latent_factors: int = 32
    num_market_tokens: int = 4
    num_heads: int = 4
    ffn_mult: int = 2
    head_hidden_dim: int = 64
    head_layers: int = 1
    dropout: float = 0.1
    residual_scale: float = 0.5
    default_temperature: float = 1.0
    portfolio_mode: str = "auto"
    return_aux: bool = True


@dataclass(slots=True)
class LowRankMarketTransformerPortfolioModelConfig:
    feature_dim: int = 24
    temporal_mixer: str = "conv"
    temporal_layers: int = 1
    temporal_heads: int = 2
    temporal_ffn_dim: int = 48
    temporal_dropout: float = 0.1
    temporal_pooling: str = "last"
    temporal_kernel_size: int = 5
    temporal_dilations: list[int] = field(default_factory=lambda: [1])
    temporal_checkpoint: bool = True
    stock_embedding_dim: int = 24
    num_latent_factors: int = 8
    num_market_tokens: int = 4
    cross_heads: int = 2
    cross_ffn_mult: int = 1
    head_hidden_dim: int = 24
    head_layers: int = 1
    dropout: float = 0.1
    default_temperature: float = 1.0
    portfolio_mode: str = "auto"
    return_aux: bool = True
    return_aux_details: bool = False


@dataclass(slots=True)
class TransformerBasePortfolioModelConfig:
    d_model: int = 64
    attention_mode: str = "latent"
    use_latent_factors: bool | None = None
    use_market_tokens: bool | None = None
    use_flash_attention: bool = True
    use_time_pos: bool = True
    use_symbol_pos: bool = True
    symbol_position_capacity: int | None = None
    input_dropout: float = 0.0
    sanitize_inputs: bool = True
    amp_native_position_add: bool = False
    temporal_self_attention_fast_path: bool = False
    compiled_cross_attention_backend: str = "auto"
    sdpa_batch_limit: int = 4096
    norm_type: str = "rmsnorm"
    ffn_type: str = "swiglu"
    qk_norm: bool = True
    rope_temporal: bool = True
    rope_base: float = 10000.0
    temporal_layers: int = 2
    temporal_heads: int = 4
    temporal_ffn_mult: int = 2
    temporal_pooling: str = "attention"
    temporal_query_mode: str = "full_then_last"
    temporal_basis_families: list[str] = field(default_factory=list)
    # Keep the full basis/checkpoint ABI while forcing selected families to
    # contribute exactly zero.  This is intended for fold-matched ablations:
    # deleting a family would resize the wide projection and make a pretrained
    # control checkpoint incomparable.
    temporal_basis_disabled_families: list[str] = field(default_factory=list)
    temporal_basis_components: int = 8
    temporal_basis_components_by_family: dict[str, int] = field(
        default_factory=dict
    )
    temporal_basis_novelty_threshold: float = 1e-4
    temporal_basis_input: str = "embedded"
    cross_layers: int = 1
    cross_heads: int = 4
    cross_ffn_mult: int = 2
    joint_layers: int = 2
    joint_heads: int = 4
    joint_ffn_mult: int = 2
    latent_layers: int = 1
    num_latent_factors: int = 16
    num_market_tokens: int = 4
    market_layers: int = 1
    head_hidden_dim: int = 64
    head_layers: int = 1
    dropout: float = 0.1
    default_temperature: float = 1.0
    portfolio_mode: str = "auto"
    portfolio_output_mode: str = "activation_l1"
    # The dedicated index-futures model may either emit 18 independent signed
    # targets (legacy) or one learnable signed exposure distributed across the
    # valid executable slots.  The latter has a genuine cash/no-trade state and
    # cannot waste gross exposure on offsetting contracts of the same index.
    futures_action_mode: str = "independent"
    # ``tanh`` preserves the historical directional head.  ``softsign`` is a
    # slower-saturating alternative for exact-integer objectives, where tanh
    # can round to exactly +/-1 and erase the exposure-head gradient.
    futures_exposure_activation: str = "tanh"
    # Zero preserves the historical unbounded allocation logits.  A positive
    # scale bounds centered logits with softsign before softmax; temperature
    # controls the input scale and both values are part of the model contract.
    futures_allocation_logit_scale: float = 0.0
    futures_allocation_temperature: float = 1.0
    # A joint stock+futures experiment should fail closed when its required
    # futures token context is absent instead of retaining a dead, context-free
    # pooling head in the optimizer.
    futures_require_joint_context: bool = False
    center_long_short_logits: bool = True
    # Optional universe-size-invariant pre-projection scale. When enabled,
    # projection-L1 consumes score_i / active_count, so score magnitude denotes
    # average gross conviction and rows can retain cash without depending on S.
    # Disabled by default for historical checkpoint compatibility.
    projection_l1_scale_by_active_count: bool = False
    # Integer all-futures policies may quantize the projected action by the
    # causally known standard/mini exposure group and one-contract cash
    # denomination.  Hard whole-unit values own forward; identity STE owns
    # backward.  This is disabled for legacy checkpoint compatibility.
    futures_denomination_aware_output: bool = False
    # Train-window-only RMS for the 17 continuous futures candidate features.
    futures_feature_rms_normalization: bool = False
    # Start the dated-margin policy from cash by zeroing its existing final
    # linear action head. No new parameters or permanent exposure cap.
    futures_flat_action_initialization: bool = False
    # Express raw action scores in prior-notional coordinates before the
    # existing margin-budget output. Uses dated input metadata, no new weights
    # or exposure ceiling; disabled models retain their historical contract.
    futures_notional_score_coordinates: bool = False
    # Observe the dated, pre-open one-contract initial margin relative to the
    # experiment's initial capital. This is information, never a size rule.
    futures_margin_amount_context: bool = False
    # Batch market coefficients, resolved against actual prior NAV/inventory
    # inside the canonical exact margin account (distinct output/checkpoint ABI).
    futures_causal_account_policy: bool = False
    futures_account_state_feedback: bool = True
    # Market-only L1 scores can be projected in batch before the exact ledger.
    futures_market_only_score_mode: str = "off"
    futures_market_gross_budget: str = "full"
    futures_underlying_score: str = "off"
    futures_issuer_route_path: str | None = None
    futures_issuer_route_sha256: str | None = None
    futures_horizon_manifest_path: str | None = None
    futures_horizon_manifest_sha256: str | None = None
    futures_one_lot_manifest_path: str | None = None
    futures_one_lot_manifest_sha256: str | None = None
    futures_margin_price_manifest_path: str | None = None
    futures_margin_price_manifest_sha256: str | None = None
    adaptive_market_manifest_path: str | None = None
    adaptive_market_manifest_sha256: str | None = None
    decision_rate_mode: str = "off"
    futures_reference_return_basis: str = "prior_trade"
    futures_hierarchy_mode: str = "off"
    futures_hierarchy_initial_gain: float = 0.0
    futures_hierarchy_manifest_path: str | None = None
    futures_hierarchy_manifest_sha256: str | None = None
    # Optional prior-mark requested net-notional/NAV cap, after account feedback.
    # Zero is requested neutrality; whole-contract execution remains authoritative.
    futures_net_notional_cap: float | None = None
    # Optional prior-only TX-beta notional/NAV cap; exclusive with the net cap.
    futures_beta_notional_cap: float | None = None
    # Prior-only TX factor residuals are learned input signals, never a hedge
    # or a replacement for the exact fee-net account return.
    futures_residual_signal_context: bool = False
    # Learned summaries shared by stock and futures tokens. Four preserves
    # historical checkpoints; larger experiments retain O(K*(stocks+slots)).
    futures_joint_market_tokens: int = 4
    # Historical models quantized group actions against one fixed reference
    # capital before the recurrent integer executor quantized them again against
    # live equity. New exact-account experiments may retain denomination context
    # while assigning all hard whole-contract choice to the executor alone.
    futures_denomination_hard_projection: bool | None = None
    # Encode session-t TAIFEX OPEN/previous-settlement gap. This changes the
    # data and model ABI and is valid only for the explicit 08:45 same-print
    # research contract.
    futures_current_open_feature: bool = False
    max_full_tokens: int = 4096
    checkpoint_blocks: bool = False
    return_aux: bool = True
    return_aux_details: bool = False
    categorical_feature_names: list[str] = field(
        default_factory=lambda: [
            "twpub_company_industry_code",
            "twpub_company_is_foreign",
            "twpub_company_has_preferred_stock",
        ]
    )
    categorical_embedding_dim: int = 4
    categorical_embedding_cardinality: int = 512


@dataclass(slots=True)
class FinancialTransformerModelConfig(TransformerBasePortfolioModelConfig):
    # Opt-in research kernels; defaults retain the historical compute contract.
    kernel_norm_backend: str = "torch"
    kernel_linear_backend: str = "torch"
    kernel_swiglu_backend: str = "torch"
    kernel_attention_backend: str = "torch"
    kernel_softmax_backend: str = "torch"
    compact_projection_compute_dtype: str = "fp32"
    factorized_compile_autotune: bool = False
    factorized_cuda_graphs: bool = False
    factorized_portfolio_cuda_graphs: bool = False
    factorized_relaxed_precision_casts: bool = False
    factorized_encoder_force_retention: bool = False
    factorized_encoder_packet_cache: bool = True
    fused_swiglu_projection: bool = False
    candle_dropout: float = 0.0
    # Optional learned low-rank mixer over every continuous raw feature before
    # the multi-basis expansion. Zero preserves historical checkpoints. A
    # power-of-two width such as 32 keeps all features while avoiding an
    # F-times-basis dense projection whose parameter count grows linearly with
    # the raw feature ABI.
    feature_bottleneck_dim: int = 0
    # Fixed feature-axis SVD over training-only RMS inputs. This is separate
    # from the temporal PCA/KLT bank and from a learned feature bottleneck.
    feature_svd_components: int = 0
    feature_svd_analysis_components: int = 128
    feature_svd_oversampling: int = 32
    feature_svd_power_iterations: int = 2
    feature_svd_seed: int = 7
    # Fit one non-centering RMS scale per raw feature from this fold's causal
    # training rows.  Zero remains zero (important because the panel uses zero
    # for unavailable point-in-time values), while large log-level features no
    # longer swamp return/flow features.  Columns absent from the training
    # history remain disabled for that fold instead of activating later through
    # random, never-trained projection weights.
    causal_feature_rms_normalization: bool = False
    causal_feature_min_active_dates: int = 1
    causal_feature_scale_epsilon: float = 1e-6
    # Opt-in exact per-decision trailing-window RMS. The training group still
    # supplies an active-feature mask; its fitted global scale is not used.
    causal_feature_window_rms_normalization: bool = False
    # Optional zero-preserving compression after train-only RMS scaling and
    # before temporal-basis decomposition. Patterns select source features;
    # availability flags and categorical IDs should remain untouched.
    causal_feature_compression: str = "none"
    causal_feature_compression_patterns: list[str] = field(default_factory=list)
    # Disabled by default so historical checkpoints retain their original AMP
    # operation order. New experiments may opt into the algebraically
    # equivalent rank-lookback contraction explicitly.
    temporal_basis_algebraic_contraction: bool = False
    # Explicit new-experiment precision contract. Shared basis reductions stay
    # FP32 when independent stock chunks accumulate their backward contributions.
    temporal_basis_fp32_contraction: bool = False
    # Explicit precision island for chunk-shape-independent temporal encoding.
    # The stock/market head may still use the configured BF16 AMP policy.
    temporal_blocks_fp32: bool = False
    # Optional stable wide feature stem: normalization/projection/activation
    # stay FP32 when independent stock chunks change GEMM/reduction shapes.
    candle_projection_fp32: bool = False
    # Lossless zero-column LayerNorm/Linear contraction. No input/parameter is
    # discarded; reordered FP32 sums opt into a fresh optimizer trajectory.
    factorized_compact_projection: bool = False
    # Versioned full-schema CSR projection; fixed input normalization and
    # source bytes may persist on GPU across updates, learned tensors may not.
    factorized_sparse_projection: bool = False
    factorized_sparse_cache_bytes: int = 8 * 1024**3
    # Zero preserves the existing 1 GiB / 128-stock compact stream limit.
    # Positive values opt into a bounded larger stream, never feature pruning.
    factorized_compact_stream_chunk_bytes: int = 0
    # Stabilize the compact stock/market attention and allocation head across
    # partitioned compilation and multiple optimizer steps; opt-in only.
    portfolio_blocks_fp32: bool = False
    # Optional identity-initialized risk odds head; stock selection is retained.
    portfolio_risk_calibration: str = "off"
    # Only immutable, fully frozen encoder outputs may persist across updates.
    factorized_frozen_encoder_cache_bytes: int = 0
    # The minute path may fuse a separately encoded causal history of completed
    # daily features.  A value of one preserves the historical broadcast-only
    # checkpoint schema; values greater than one create a new model contract.
    daily_context_lookback: int = 1
    daily_context_layers: int = 0
    daily_context_pooling: str = "last"


@dataclass(slots=True)
class ExecutablePortfolioTransformerModelConfig(FinancialTransformerModelConfig):
    # Ablation-safe switch for the learned execution-context conditioning
    # branch.  Point-in-time context is still required and the exact hard
    # direction gate still applies when this is false; only the learned
    # context encoder/fusion is removed.
    use_execution_context_features: bool = True
    # Width of the learned adapter that conditions the stock representation on
    # point-in-time execution permissions and reference-notional capacities.
    execution_context_hidden_dim: int = 32
    # v2 contains only opening-time permissions plus prior-session capacities;
    # v1 also exposed close outcomes and is not checkpoint-compatible.
    execution_context_schema_version: int = 2


@dataclass(slots=True)
class GradientBoostedPortfolioTransformerConfig:
    d_model: int = 64
    temporal_layers: int = 2
    temporal_heads: int = 4
    temporal_ffn_mult: int = 2
    market_layers: int = 1
    market_heads: int = 4
    market_ffn_mult: int = 2
    num_market_tokens: int = 4
    head_hidden_dim: int = 64
    head_layers: int = 1
    dropout: float = 0.1
    input_dropout: float = 0.0
    use_time_pos: bool = True
    use_symbol_pos: bool = False
    dynamic_market_tokens: bool = True
    dynamic_token_gate_init: float = 0.1
    num_residual_stages: int = 2
    stage_eta: list[float] = field(default_factory=lambda: [0.5, 0.25])
    trainable_eta: bool = True
    eta_max: float = 1.0
    detach_stage_condition: bool = True
    default_temperature: float = 1.0
    portfolio_mode: str = "auto"
    portfolio_output_mode: str = "projection_l1"
    center_final_logits: bool = True
    return_aux: bool = True
    return_aux_details: bool = False


@dataclass(slots=True)
class BottleneckPortfolioAutoencoderConfig:
    d_model: int = 128
    z_dim: int = 32
    temporal_type: str = "gru"
    temporal_layers: int = 1
    asset_encoder_type: str = "transformer"
    asset_encoder_layers: int = 2
    n_heads: int = 4
    num_inducing_points: int = 32
    ffn_mult: int = 2
    dropout: float = 0.1
    long_short: bool = True
    noise_std: float = 0.01
    return_aux: bool = True


@dataclass(slots=True)
class CrossSectionalTemporalPortfolioModelConfig:
    dropout: float = 0.1
    regime_classes: int = 3
    candidate_k: int = 64
    trade_k: int = 10
    scorer_hidden: int = 128
    scorer_blocks: int = 2
    d_model: int = 128
    heads: int = 4
    layers: int = 2


@dataclass(slots=True)
class MultitaskLossConfig:
    rank_ic_weight: float = 0.20
    return_rank_ic_weight: float = 0.0
    direction_weight: float = 0.05
    volatility_regime_weight: float = 0.05
    concentration_weight: float = 0.005
    net_exposure_weight: float = 0.0
    regime_up_threshold: float = 0.002
    regime_down_threshold: float = -0.002


@dataclass(slots=True)
class FactorGeneralizationLossConfig:
    slope_tstat_weight: float = 1.0
    rank_ic_weight: float = 0.5
    factor_sharpe_weight: float = 0.25
    block_stability_weight: float = 0.20
    regime_stability_weight: float = 0.20
    consistency_weight: float = 0.05
    net_exposure_weight: float = 0.05
    gross_exposure_weight: float = 0.02
    concentration_weight: float = 0.02
    turnover_weight: float = 0.02
    score_l2_weight: float = 0.001
    factor_temperature: float = 1.0
    block_count: int = 4
    worst_fraction: float = 0.25
    augmentation_feature_dropout: float = 0.10
    augmentation_stock_dropout: float = 0.05
    augmentation_time_dropout: float = 0.05
    augmentation_noise_std: float = 0.01


@dataclass(slots=True)
class PortfolioAutoencoderLossConfig:
    lambda_turnover: float = 0.1
    lambda_concentration: float = 0.01
    lambda_latent: float = 0.001


@dataclass(slots=True)
class LightGBMModelConfig:
    use_gpu: bool = True
    gpu_device_id: int = 0
    n_estimators: int = 300
    num_leaves: int = 63
    max_depth: int = -1
    learning_rate: float = 0.05
    subsample: float = 0.9
    colsample_bytree: float = 0.9
    reg_lambda: float = 1.0
    n_jobs: int = -1
    random_state: int = 42


@dataclass(slots=True)
class XGBoostModelConfig:
    use_gpu: bool = True
    gpu_device_id: int = 0
    n_estimators: int = 300
    max_depth: int = 8
    learning_rate: float = 0.05
    subsample: float = 0.9
    colsample_bytree: float = 0.9
    reg_lambda: float = 1.0
    n_jobs: int = -1
    random_state: int = 42


@dataclass(slots=True)
class ClassicalModelConfig:
    """Full-window classical baselines; execution remains owned by the trainer."""
    kind: str = "ridge"
    backend: str = "cpu"
    gpu_device_id: int = 0
    threads: int = 16
    batch_rows: int = 1024
    cache_root: str = "artifacts/data_preparation/classical_full_window_v1"
    cache_bytes: int = 2147483648
    host_memory_budget_gib: float = 300.0
    device_memory_budget_gib: float = 26.0
    max_bin: int = 63
    bin_sample_count: int = 20000
    max_depth: int = 6
    num_leaves: int = 31
    learning_rate: float = 0.05
    reg_lambda: float = 1.0
    min_data_in_leaf: int = 100
    ridge_alpha: float = 1.0
    ridge_tolerance: float = 1e-5
    ridge_max_iter: int = 1000
    rank_levels: int = 16


@dataclass(slots=True)
class TrainingConfig:
    non_blocking_transfer: bool
    model_name: str = "financial_transformer"
    seed: int = 42
    multi_gpu_strategy: str = "auto"
    ddp_bucket_cap_mb: int = 4
    ddp_broadcast_buffers: bool = True
    ddp_trajectory_gradient_sync: str = "batch"
    # Independent configured annual physical accounts are owned by one rank.
    # Local actions never leave that rank; date-weighted gradients reduce once.
    day_trade_annual_episode_sharding: bool = False
    day_trade_annual_episode_world_size: int = 2
    # Keep the policy model time-sharded under DDP, then transpose the action
    # and execution tensors to contiguous symbol shards for the recurrent
    # carrying ledger. PyTorch functional collectives own autograd; there is no
    # handwritten distributed VJP.
    distributed_symbol_sharded_ledger: bool = False
    # Replicated-ledger DDP needs global chronological execution metadata, but
    # every rank already owns the same immutable panel.  When enabled, gather
    # only differentiable model actions and slice returns/masks/capacities from
    # the rank-local panel instead of retransmitting them over NCCL.
    distributed_replicated_ledger_local_metadata: bool = False
    # Measurement-preserving ablation switches for the symbol-sharded executor.
    # They change only collective launch structure, never ledger mathematics.
    distributed_symbol_sharded_pack_metadata: bool = True
    distributed_symbol_sharded_pack_scalars: bool = True
    distributed_symbol_sharded_skip_noop_collectives: bool = True
    enable_torch_compile: bool = True
    # Runtime-only activation storage. False retains the selected direct
    # encoder's activations only when its bounded CUDA memory guard admits it;
    # otherwise the ordinary non-reentrant checkpoint path remains in use.
    factorized_encoder_checkpoint: bool = True
    auto_torch_compile_sharpe: bool = False
    torch_compile_mode: str = "reduce-overhead"
    torchinductor_cache_dir: str = "~/.cache/torchinductor"
    triton_cache_dir: str = "~/.cache/triton"
    cuda_cache_path: str = "~/.cache/nv_cuda"
    compile_loss: bool | None = None
    # Whole-contract selection is nondifferentiable.  When enabled for the
    # all-futures integer mode, train on the grouped, quantization-aware cash
    # relaxation and reserve the exact integer ledger for validation/test.
    # This avoids carrying a stale discrete account across optimizer steps.
    futures_portfolio_training_surrogate_only: bool = False
    # Exact forward account; train-only recovery after absorbing failure. The
    # all-futures mode uses a shadow account. The 08:45 minute mode uses adjacent
    # executable basket slopes and counterfactual days, with the same deadline.
    futures_portfolio_recoverable_backward: bool = False
    # Replay unchanged futures tensor operations to reduce CUDA launch overhead.
    # Runtime-only acceleration; the accounting and optimizer ABI is unchanged.
    futures_cuda_graph: bool = False
    futures_funding_compile: bool = False
    futures_recurrent_fusion: bool = False
    futures_policy_implicit_entmax_backward: bool = False
    futures_mgda_record_log_gradient: bool = False
    futures_mgda_refresh_interval: int = 1
    futures_replay_recorded_market_packet: bool = False
    # Minute-only opt-in: retain the feasible inward basket secant when entry
    # capacity is saturated. False preserves the v3-v5 optimization contract.
    futures_minute_saturation_recovery: bool = False
    # execution_utility compares exact basket log returns/failure utility and
    # restores failed baskets toward cash. The default retains v3-v6 slopes.
    futures_minute_recovery_objective: str = "residual_notional"
    # Preserve one policy parameter vector over the complete chronological
    # account trajectory. Batches remain bounded truncated-BPTT chunks, while
    # AdamW and the step scheduler advance exactly once after the full epoch.
    futures_portfolio_optimizer_step_per_trajectory: bool = False
    # Optional training-only exact step acceptance. Replays the full account
    # and backtracks Adam proposals against this maximum drawdown magnitude.
    futures_training_max_drawdown: float | str | None = None
    futures_training_risk_tangent: bool = False
    futures_training_risk_interior: bool = False
    # Rejected proposals always roll back. This controls only whether an
    # exhausted tangent search also ends training before validation patience.
    futures_training_stop_on_rejected_step: bool = True
    # The physical Taiwan day-trade account is recurrent whenever an unfilled
    # position becomes margin inventory.  Keep one policy parameter vector for
    # the complete chronological epoch so every bounded FIFO chunk belongs to
    # the same policy that validation replays.  This is deliberately opt-in so
    # historical batch-cadence artifacts remain reproducible.
    day_trade_optimizer_step_per_trajectory: bool = False
    # Backward-only one-lot utility for actions rejected by board-lot sizing.
    # Forward execution, validation and checkpoint selection stay exact.
    day_trade_sub_lot_recovery: bool = False
    day_trade_dense_allocation_backward: bool = False
    # Match annual fresh-capital validation with independent calendar-year
    # training accounts. Never use this to reset a carrying/live account.
    day_trade_training_annual_episodes: bool = False
    # Daily crypto shares the bounded recurrent executor. Keep one policy for
    # all training dates and weight each chunk by its valid-date count before
    # one optimizer update; this is an opt-in optimization-semantic change.
    crypto_optimizer_step_per_trajectory: bool = False
    # Executor-only optimization: compile the panel-slab model with a symbolic
    # stock axis so expanding walk-forward folds can reuse one Inductor graph.
    # Batch/time/feature axes remain static and assets are never padded.
    compile_model_dynamic_symbols: bool = False
    # Executor-only optimization: keep the train batch/time axis static while
    # allowing one compiled canonical-loss graph to serve changing symbol
    # counts across expanding walk-forward folds.
    compile_loss_dynamic_symbols: bool = False
    # Compile a separate inference-mode fixed-shape panel-slab forward for
    # repeated validation/test passes. This never shares the train autograd
    # graph because grad mode is a distinct compiler ABI.
    compile_eval_model: bool = False
    loss_portfolio_activation: str = "auto"
    loss_min_trade_weight: float | None = None
    warm_start_from_previous_fold: bool = False
    # Optional fold-matched initialization from a completed, older strategy.
    # This is deliberately separate from resume/warm-start: optimizer state is
    # never imported and the target run keeps its own execution/loss contract.
    pretrained_initialization_root: str | None = None
    pretrained_initialization_fold_policy: str = "matching_train_and_validation_years"
    pretrained_initialization_feature_adapter: str = "none"
    # Symbol-axis drift is rejected by default. The explicit permutation-
    # invariant superset mode is legal only when both source and target prove
    # that learned symbol-position identity is disabled.
    pretrained_initialization_symbol_adapter: str = "exact"
    pretrained_initialization_require_exact_backbone: bool = True
    pretrained_initialization_validation_guard: bool = False
    # A solvent transferred exact-account policy can still be strictly worse
    # than holding cash.  When enabled, epoch zero must improve on the
    # analytically flat exact-account loss before it may seed checkpoint_best.
    pretrained_initialization_require_improvement_over_flat_cash: bool = False
    pretrained_initialization_trainable_parameter_prefixes: list[str] = field(
        default_factory=list
    )
    chunk_rows: int = 0
    eval_model_chunk_rows: int | str = "auto"
    eval_backtest_chunk_rows: int = 512
    eval_backtest_chunk_rows_auto: bool = True
    eval_backtest_compile: bool | None = None
    eval_auto_chunk_rows_cap: int = 16
    train_symbol_compaction: str = "none"
    train_symbol_compaction_bucket_size: int = 0
    backtest_autotune: bool = True
    backtest_compile: bool = True
    backtest_compile_stateful: bool = True
    backtest_compile_dynamic: bool = False
    # Capture the already-compiled one-day Taiwan transition replays as one
    # autograd-aware CUDA Graph.  This avoids launch overhead without asking
    # Inductor to unroll and code-generate a pathological full-horizon FX graph.
    tw_dual_session_cuda_graph: bool = False
    # Compile Taiwan's sequential settlement ledger in bounded time chunks.
    # Zero disables chunk compilation; eight avoids full-horizon graph blowup.
    tw_continuous_compile_chunk_rows: int = 8
    # Bound reverse-mode recurrence without changing the forward settlement
    # ledger. Zero keeps full-horizon BPTT; a positive value detaches only the
    # carried normalized account state at this many-session boundaries.
    tw_continuous_gradient_horizon_rows: int = 32
    inference_backtest_autotune: bool | None = None
    inference_backtest_compile: bool | None = None
    backtest_verbose: bool = False
    strict_no_fallback: bool = False
    backtest_checkpoint_chunk_rows: int = 0
    # Omit the redundant insolvency-mask replay only after the exact first-pass
    # intraday NAV is certified positive for the whole truncated-BPTT batch.
    day_trade_event_compression: bool = True
    # Sparse event packing changes FP64 reduction order and remains opt-in.
    day_trade_sparse_events: bool = False
    # Fixed compile ABI used only by the sparse-event experiment.
    day_trade_sparse_event_slots: int = 262144
    runtime_shape_check: bool = False
    allow_dynamic_symbols: bool = True
    lookback: int = 1
    # Fold-training-only PCA execution controls. Default keeps the historical
    # lag schedule and ambient CPU pool; neither changes feature ownership.
    temporal_basis_covariance_lag_batch_size: int = 1
    temporal_basis_covariance_cpu_threads: int | None = None
    batch_size_train: int = 32
    batch_size_eval: int = 32
    # tw_minute interprets batch_size_train/eval as independent trading days.
    # Decisions remain sequential inside each day and are vectorized in fixed
    # chunks so overlapping lookback rows are projected only once.
    minute_decision_chunk_rows: int = 8
    # Evaluation has no autograd workspace, so its capacity optimum can differ
    # from training. None preserves the historical shared-chunk behavior.
    minute_eval_decision_chunk_rows: int | None = None
    # Preserve the recurrent computation graph across every decision chunk so
    # later turnover and forced-close costs reach the actions that caused them.
    minute_full_day_credit_assignment: bool = False
    # Recompute each minute policy chunk during the full-day backward pass.
    # This preserves exact cross-chunk gradients without retaining a complete
    # session of Transformer activations in VRAM.
    minute_full_day_activation_checkpoint: bool = False
    # Apply an exact-fee-scaled proximal update against executed holdings inside
    # the sequential ledger.  The multiplier is dimensionless; 1.0 uses the
    # applicable one-way fee as the soft-threshold strength.
    minute_stateful_proximal_allocator: bool = False
    minute_proximal_cost_multiplier: float = 1.0
    minute_cache_days_on_cpu: bool = True
    minute_cpu_cache_gb: float = 64.0
    minute_data_workers: int = 4
    min_batch_size: int = 1
    auto_batch_size: bool = False
    vram_budget_gb: float = 8.0
    vram_safety_margin_gb: float = 1.0
    target_vram_fraction: float = 0.85
    epochs: int = 10
    early_stopping_no_improve_ratio: float = 0.2
    # Zero retains the historical coupling to epochs; a positive value keeps
    # patience fixed when a longer maximum run is selected.
    early_stopping_reference_epochs: int = 0
    early_stopping_min_delta: float = 0.0
    best_checkpoint_max_epoch: int = 0
    val_interval_epochs: int = 1
    curve_test_interval: int = 1
    record_epoch_curve: bool = True
    curve_plot_interval: int = 1
    curve_plot_async: bool = True
    plot_backend: str = "auto"
    epoch_test_curve: bool = True
    defer_epoch_curve_plot_until_end: bool = True
    debug_timing_sync: bool = False
    explain_after_each_fold: bool = False
    explain_top_k: int = 20
    explain_max_rows: int = 32
    explain_ig_steps: int = 0
    explain_ig_batch_size: int = 1
    explain_sample_method: str = "even"
    explain_perturb: bool = False
    explain_perturb_batch_size: int = 1
    explain_perturb_max_auto_batch_size: int = 1
    explain_perturb_max_input_elements: int = 8_000_000
    explain_counterfactual_compile: bool = False
    explain_write_plots: bool = False
    explain_report_style: str = "none"
    explain_plot_theme: str = "paper"
    explain_standard_plots: bool = False
    explain_interactive_plots: bool = False
    explain_shap_enabled: bool = False
    explain_shap_mode: str = "score_head_surrogate"
    explain_j_lens_enabled: bool = False
    explain_j_lens_intervention_fraction: float = 0.01
    explain_case_study_top_k: int = 5
    explain_regime_analysis: bool = False
    explain_fold_stability: bool = False
    explain_umap_enabled: bool = False
    explain_umap_max_points: int = 1000
    explain_umap_max_projections: int = 0
    explain_umap_n_neighbors: int = 15
    explain_umap_min_dist: float = 0.1
    explain_cross_asset_enabled: bool = False
    explain_cross_asset_max_sources: int = 8
    explain_cross_asset_max_targets: int = 8
    explain_cross_asset_top_edges: int = 150
    explain_cross_asset_source_chunk_size: int = 1
    explain_cross_asset_max_repeated_rows: int = 48
    explain_cross_asset_perturb_scale: float = 1.0
    explain_cross_asset_shocks: list[str] = field(
        default_factory=lambda: [
            "zero",
            "momentum",
            "gap",
            "volume",
            "volatility",
            "liquidity",
        ]
    )
    explain_cross_asset_attention_flow: bool = True
    explain_cross_asset_attention_capture_rows: int = 1
    explain_cross_asset_validated_transmission: bool = True
    explain_cross_asset_role_embedding: bool = False
    explain_cross_asset_graph_backend: str = "cugraph"
    explain_cross_asset_graph_benchmark_min_edges: int = 1_000_000
    explain_cross_asset_graph_explainability: bool = True
    explain_cross_asset_graph_betweenness_max_vertices: int = 512
    explain_cross_asset_graph_plot_max_nodes: int = 80
    table_output_format: str = "csv"
    save_daily_weights_table: bool = True
    save_integer_share_daily_weights_table: bool = True
    save_integer_share_holdings_table: bool = True
    backtest_artifact_compression: str = "none"
    save_best_val_artifacts: bool = False
    save_best_val_fold_artifacts: bool = False
    save_best_val_fold_plots: bool = False
    postprocess_benchmark_after_fold: bool = False
    postprocess_benchmark_after_best_val: bool = False
    postprocess_benchmark_split: str = "test"
    postprocess_benchmark_activations: str = "identity,softsign,tanh,isru,erf,atan,gd"
    postprocess_benchmark_thresholds: str = (
        "0,0.0001,0.00025,0.0005,0.001,0.0025,0.005,0.01,0.02"
    )
    postprocess_benchmark_rank_metric: str = "sharpe"
    postprocess_benchmark_plot_metrics: str = "sharpe,sortino,cumulative_return"
    postprocess_benchmark_plot_top_n: int = 20
    postprocess_benchmark_backtest_compile: bool = False
    postprocess_benchmark_max_rows: int = 0
    postprocess_benchmark_strict: bool = False
    cache_train_tensors_on_gpu: bool = True
    cache_eval_tensors_on_gpu: bool = True
    cache_train_features_in_amp_dtype: bool = False
    learning_rate: float = 1e-3
    optimizer_name: str = "adamw"
    optimizer_options: dict[str, Any] = field(default_factory=dict)
    sharpness_mode: str = "none"
    sharpness_radius: float = 0.0
    sharpness_alpha: float = 1.0
    enable_lr_scheduler: bool = True
    lr_scheduler: str = "none"  # "none", "cosine", "step", "plateau"
    lr_scheduler_t_max: int = 0
    lr_scheduler_eta_min: float = 1e-5
    lr_scheduler_warmup_steps: int = 0
    lr_scheduler_step_size: int = 50
    lr_scheduler_gamma: float = 0.5
    lr_scheduler_patience: int = 5
    lr_scheduler_threshold: float = 1e-4
    weight_decay: float = 1e-5
    grad_clip_norm: float = 1.0
    finite_check_interval_steps: int = 0
    checkpoint_finite_check: bool = True
    loss_type: str = (
        "mse"  # "mse", "pure_rank", "rank_ic", "sharpe", "sortino", "log_utility", etc.
    )
    mlp: MLPModelConfig = field(default_factory=MLPModelConfig)
    ft_transformer: FTTransformerModelConfig = field(
        default_factory=FTTransformerModelConfig
    )
    tabular_resnet: TabularResNetModelConfig = field(
        default_factory=TabularResNetModelConfig
    )
    multi_stock_tcn: MultiStockTCNModelConfig = field(
        default_factory=MultiStockTCNModelConfig
    )
    efficient_tcn_tabular_set_portfolio: EfficientTCNTabularSetPortfolioModelConfig = (
        field(default_factory=EfficientTCNTabularSetPortfolioModelConfig)
    )
    latent_factor_market_token_portfolio: LatentFactorMarketTokenPortfolioModelConfig = field(
        default_factory=LatentFactorMarketTokenPortfolioModelConfig
    )
    low_rank_market_transformer_portfolio: LowRankMarketTransformerPortfolioModelConfig = field(
        default_factory=LowRankMarketTransformerPortfolioModelConfig
    )
    transformer_base_portfolio: TransformerBasePortfolioModelConfig = field(
        default_factory=TransformerBasePortfolioModelConfig
    )
    financial_transformer: FinancialTransformerModelConfig = field(
        default_factory=FinancialTransformerModelConfig
    )
    executable_portfolio_transformer: ExecutablePortfolioTransformerModelConfig = field(
        default_factory=ExecutablePortfolioTransformerModelConfig
    )
    gradient_boosted_portfolio_transformer: GradientBoostedPortfolioTransformerConfig = field(
        default_factory=GradientBoostedPortfolioTransformerConfig
    )
    bottleneck_portfolio_autoencoder: BottleneckPortfolioAutoencoderConfig = field(
        default_factory=BottleneckPortfolioAutoencoderConfig
    )
    tcn_hybrid_tabular_resnet: TCNHybridTabularResNetModelConfig = field(
        default_factory=TCNHybridTabularResNetModelConfig
    )
    temporal_tabular_resnet: TemporalTabularResNetModelConfig = field(
        default_factory=TemporalTabularResNetModelConfig
    )
    cross_sectional_temporal_portfolio_model: CrossSectionalTemporalPortfolioModelConfig = field(
        default_factory=CrossSectionalTemporalPortfolioModelConfig
    )
    multitask_loss: MultitaskLossConfig = field(default_factory=MultitaskLossConfig)
    factor_generalization_loss: FactorGeneralizationLossConfig = field(
        default_factory=FactorGeneralizationLossConfig
    )
    portfolio_autoencoder_loss: PortfolioAutoencoderLossConfig = field(
        default_factory=PortfolioAutoencoderLossConfig
    )
    lightgbm: LightGBMModelConfig = field(default_factory=LightGBMModelConfig)
    xgboost: XGBoostModelConfig = field(default_factory=XGBoostModelConfig)
    classical: ClassicalModelConfig = field(default_factory=ClassicalModelConfig)


@dataclass(slots=True)
class EvaluationConfig:
    gamma_sharpe: float = 1.0
    gamma_excess: float = 1.0
    gamma_cvar: float = 1.0
    cvar_alpha: float = 0.95
    gamma_drawdown: float = 0.0
    drawdown_target: float = 0.2
    gamma_turnover: float = 0.0
    gamma_underperformance: float = 1.0
    excess_target: float = 0.0
    cvar_budget: float = 0.03
    drawdown_budget: float = 0.2
    turnover_budget: float = 0.3
    gamma_cvar_budget: float = 1.0
    gamma_drawdown_budget: float = 1.0
    gamma_turnover_budget: float = 0.0
    eval_log_utility_pre_log_power: float = 0.0
    eval_log_utility_periods_per_year: float = 252.0
    eval_log_utility_log_shift: float = 0.0
    log_utility_risk_aversion: float = 0.0
    log_utility_downside_aversion: float = 0.0
    log_utility_benchmark_shortfall_aversion: float = 0.0


@dataclass(slots=True)
class ExperimentConfig:
    experiment_name: str
    runner: RunnerConfig
    environment: EnvironmentConfig
    data: DataConfig
    walk_forward: WalkForwardConfig
    trading: TradingConfig
    training: TrainingConfig
    evaluation: EvaluationConfig


def _nested_training_schemas() -> dict[str, type[Any]]:
    return {
        "mlp": MLPModelConfig,
        "ft_transformer": FTTransformerModelConfig,
        "tabular_resnet": TabularResNetModelConfig,
        "multi_stock_tcn": MultiStockTCNModelConfig,
        "efficient_tcn_tabular_set_portfolio": EfficientTCNTabularSetPortfolioModelConfig,
        "latent_factor_market_token_portfolio": LatentFactorMarketTokenPortfolioModelConfig,
        "low_rank_market_transformer_portfolio": LowRankMarketTransformerPortfolioModelConfig,
        "transformer_base_portfolio": TransformerBasePortfolioModelConfig,
        "financial_transformer": FinancialTransformerModelConfig,
        "executable_portfolio_transformer": ExecutablePortfolioTransformerModelConfig,
        "gradient_boosted_portfolio_transformer": GradientBoostedPortfolioTransformerConfig,
        "bottleneck_portfolio_autoencoder": BottleneckPortfolioAutoencoderConfig,
        "tcn_hybrid_tabular_resnet": TCNHybridTabularResNetModelConfig,
        "temporal_tabular_resnet": TemporalTabularResNetModelConfig,
        "cross_sectional_temporal_portfolio_model": CrossSectionalTemporalPortfolioModelConfig,
        "multitask_loss": MultitaskLossConfig,
        "factor_generalization_loss": FactorGeneralizationLossConfig,
        "portfolio_autoencoder_loss": PortfolioAutoencoderLossConfig,
        "lightgbm": LightGBMModelConfig,
        "xgboost": XGBoostModelConfig,
        "classical": ClassicalModelConfig,
    }


def _validate_raw_config_bool_types(raw: dict[str, Any]) -> None:
    section_schemas: dict[str, type[Any]] = {
        "runner": RunnerConfig,
        "environment": EnvironmentConfig,
        "data": DataConfig,
        "walk_forward": WalkForwardConfig,
        "trading": TradingConfig,
        "training": TrainingConfig,
        "evaluation": EvaluationConfig,
    }
    for section_name, schema in section_schemas.items():
        payload = raw.get(section_name)
        if payload is None:
            continue
        if not isinstance(payload, dict):
            raise ValueError(f"Config section {section_name!r} must be a YAML mapping")
        _validate_config_bool_values(payload, schema, section=section_name)

    training = raw.get("training")
    if not isinstance(training, dict):
        return
    for section_name, schema in _nested_training_schemas().items():
        payload = training.get(section_name)
        if payload is None:
            continue
        if not isinstance(payload, dict):
            raise ValueError(
                f"Config section 'training.{section_name}' must be a YAML mapping"
            )
        _validate_config_bool_values(
            payload, schema, section=f"training.{section_name}"
        )


def _merge_defaults(raw: dict[str, Any]) -> dict[str, Any]:
    runner = raw.setdefault("runner", {})
    _set_dataclass_defaults(runner, RunnerConfig)

    walk_forward = raw.setdefault("walk_forward", {})
    _set_dataclass_defaults(walk_forward, WalkForwardConfig)
    walk_forward["lookback_context"] = normalize_lookback_context(
        walk_forward["lookback_context"]
    )
    walk_forward['year_boundary_mode'] = normalize_year_boundary_mode(walk_forward['year_boundary_mode'])
    if walk_forward['year_boundary_mode'] == 'lookback_shifted' and walk_forward['lookback_context'] != 'panel_history':
        raise ValueError('lookback_shifted requires panel_history; split_only would discard the warmup twice')
    if walk_forward["split_start_year"] is not None:
        walk_forward["split_start_year"] = int(walk_forward["split_start_year"])

    environment = raw.setdefault("environment", {})
    _set_dataclass_defaults(environment, EnvironmentConfig)
    environment["cpu_threads"] = _normalize_optional_positive_int(
        environment.get("cpu_threads"),
        field_name="environment.cpu_threads",
    )
    environment["torch_compile_threads"] = _normalize_optional_positive_int(
        environment.get("torch_compile_threads"),
        field_name="environment.torch_compile_threads",
    )

    training = raw.setdefault("training", {})
    from stockagent.training.optimizer_config import normalized_optimizer_options, normalized_sharpness_options
    optimizer_name = str(training.get("optimizer_name", "adamw")).strip().lower()
    optimizer_options = training.get("optimizer_options", {})
    normalized_optimizer_options(optimizer_name, optimizer_options)
    training["optimizer_name"] = optimizer_name
    training["optimizer_options"] = optimizer_options
    sharpness = normalized_sharpness_options(
        training.get("sharpness_mode", "none"), training.get("sharpness_radius", 0.),
        training.get("sharpness_alpha", 1.))
    training.update({f"sharpness_{key}": value for key, value in sharpness.items()})
    if "eval_backtest_engine" in training:
        raise ValueError(
            "training.eval_backtest_engine has been removed; "
            "eval/test backtests use the canonical Torch engine plus optional torch.compile."
        )
    legacy_batch_size = training.pop("batch_size", None)
    if legacy_batch_size is not None:
        training.setdefault("batch_size_train", legacy_batch_size)
        training.setdefault("batch_size_eval", legacy_batch_size)

    # This key was exposed for several releases but was never consumed by any
    # executor.  Accept the historical no-op default so existing configs keep
    # loading, while rejecting non-default values rather than pretending that
    # symbol subsampling happened.
    legacy_symbol_subsample = training.pop("train_symbol_subsample_ratio", None)
    if legacy_symbol_subsample is not None and float(legacy_symbol_subsample) != 1.0:
        raise ValueError(
            "training.train_symbol_subsample_ratio was removed because symbol "
            "subsampling was never implemented; remove the key (only the legacy "
            "no-op value 1.0 can be migrated)."
        )

    # Scheduler cadence was exposed as a setting but never selected runtime
    # behavior: warmup-cosine always steps per batch and every other scheduler
    # always steps per epoch. Accept historical spellings while removing the
    # misleading public knob.
    legacy_scheduler_interval = training.pop("lr_scheduler_interval", None)
    if legacy_scheduler_interval is not None:
        normalized_interval = str(legacy_scheduler_interval).strip().lower()
        if normalized_interval not in {"step", "batch", "epoch"}:
            raise ValueError(
                "training.lr_scheduler_interval was removed because scheduler "
                "cadence is fixed by scheduler type; legacy values must be one "
                "of: step, batch, epoch."
            )

    legacy_table_aliases = {
        "save_daily_weights_csv": "save_daily_weights_table",
        "save_integer_share_daily_weights_csv": "save_integer_share_daily_weights_table",
        "save_integer_share_holdings_csv": "save_integer_share_holdings_table",
    }
    for legacy_key, canonical_key in legacy_table_aliases.items():
        legacy_value = training.pop(legacy_key, None)
        if legacy_value is not None and type(legacy_value) is not bool:
            raise ValueError(
                f"training.{legacy_key} must use YAML true/false, got "
                f"{legacy_value!r} ({type(legacy_value).__name__})"
            )
        if legacy_value is not None:
            training.setdefault(canonical_key, legacy_value)

    # Preserve the historical master-switch shorthand before dataclass defaults
    # make it impossible to distinguish an omitted child flag from explicit false.
    if (
        "save_best_val_artifacts" not in training
        and "save_best_val_fold_artifacts" in training
    ):
        training["save_best_val_artifacts"] = training["save_best_val_fold_artifacts"]
    if (
        "save_best_val_fold_artifacts" not in training
        and "save_best_val_artifacts" in training
    ):
        training["save_best_val_fold_artifacts"] = training["save_best_val_artifacts"]
    if (
        "save_best_val_fold_plots" not in training
        and "save_best_val_fold_artifacts" in training
    ):
        training["save_best_val_fold_plots"] = training["save_best_val_fold_artifacts"]

    nested_training_keys = set(_nested_training_schemas())
    _set_dataclass_defaults(training, TrainingConfig, exclude=nested_training_keys)

    multi_gpu_strategy = (
        str(training["multi_gpu_strategy"]).strip().lower().replace("-", "_")
    )
    multi_gpu_aliases = {
        "": "none",
        "0": "none",
        "false": "none",
        "off": "none",
        "no": "none",
        "single": "none",
        "single_gpu": "none",
        "auto": "auto",
        "ddp": "distributed_data_parallel",
        "distributed": "distributed_data_parallel",
        "distributed_data_parallel": "distributed_data_parallel",
        "torch_ddp": "distributed_data_parallel",
    }
    if multi_gpu_strategy in {
        "dp",
        "dataparallel",
        "data_parallel",
        "torch_data_parallel",
    }:
        raise ValueError(
            "training.multi_gpu_strategy='data_parallel' has been removed; "
            "use 'distributed_data_parallel' with torchrun"
        )
    multi_gpu_strategy = multi_gpu_aliases.get(multi_gpu_strategy, multi_gpu_strategy)
    if multi_gpu_strategy not in {"auto", "none", "distributed_data_parallel"}:
        raise ValueError(
            "training.multi_gpu_strategy must be one of: auto, none, distributed_data_parallel"
        )
    training["multi_gpu_strategy"] = multi_gpu_strategy
    training["ddp_bucket_cap_mb"] = int(training["ddp_bucket_cap_mb"])
    training["ddp_broadcast_buffers"] = bool(training["ddp_broadcast_buffers"])
    trajectory_sync = str(training["ddp_trajectory_gradient_sync"]).strip().lower()
    if trajectory_sync not in {"batch", "trajectory"}:
        raise ValueError("training.ddp_trajectory_gradient_sync must be batch or trajectory")
    if trajectory_sync == "trajectory" and not any(training[key] for key in (
        "futures_portfolio_optimizer_step_per_trajectory",
        "day_trade_optimizer_step_per_trajectory", "crypto_optimizer_step_per_trajectory",
    )):
        raise ValueError("trajectory DDP synchronization requires a full-trajectory optimizer update")
    training["ddp_trajectory_gradient_sync"] = trajectory_sync
    training["day_trade_annual_episode_sharding"] = bool(training["day_trade_annual_episode_sharding"])
    training["day_trade_annual_episode_world_size"] = int(training["day_trade_annual_episode_world_size"])
    if training["day_trade_annual_episode_world_size"] < 2:
        raise ValueError("annual episode ownership requires at least two configured ranks")
    if training["day_trade_annual_episode_sharding"] and (
            not training["day_trade_training_annual_episodes"]
            or not training["day_trade_optimizer_step_per_trajectory"]
            or trajectory_sync != "trajectory" or training["ddp_broadcast_buffers"]
            or training["distributed_symbol_sharded_ledger"]
            or multi_gpu_strategy not in {"auto", "distributed_data_parallel"}):
        raise ValueError("annual episode sharding requires annual physical accounts, trajectory synchronization, immutable buffers and DDP")
    training["temporal_basis_covariance_lag_batch_size"] = int(
        training["temporal_basis_covariance_lag_batch_size"]
    )
    if training["temporal_basis_covariance_lag_batch_size"] < 1:
        raise ValueError("training.temporal_basis_covariance_lag_batch_size must be positive")
    if (training["temporal_basis_covariance_cpu_threads"] is not None
            and int(training["temporal_basis_covariance_cpu_threads"]) < 1):
        raise ValueError("training.temporal_basis_covariance_cpu_threads must be positive or null")
    training["temporal_basis_covariance_cpu_threads"] = _normalize_optional_positive_int(
        training["temporal_basis_covariance_cpu_threads"],
        field_name="training.temporal_basis_covariance_cpu_threads",
    )
    training["tw_continuous_compile_chunk_rows"] = max(
        0,
        int(training["tw_continuous_compile_chunk_rows"]),
    )
    training["tw_continuous_gradient_horizon_rows"] = max(
        0,
        int(training["tw_continuous_gradient_horizon_rows"]),
    )
    training["minute_decision_chunk_rows"] = max(
        1, int(training["minute_decision_chunk_rows"])
    )
    if training["minute_eval_decision_chunk_rows"] is not None:
        training["minute_eval_decision_chunk_rows"] = max(
            1, int(training["minute_eval_decision_chunk_rows"])
        )
    training["minute_full_day_credit_assignment"] = bool(
        training["minute_full_day_credit_assignment"]
    )
    training["minute_full_day_activation_checkpoint"] = bool(
        training["minute_full_day_activation_checkpoint"]
    )
    if (
        training["minute_full_day_activation_checkpoint"]
        and not training["minute_full_day_credit_assignment"]
    ):
        raise ValueError(
            "training.minute_full_day_activation_checkpoint requires "
            "training.minute_full_day_credit_assignment"
        )
    training["minute_stateful_proximal_allocator"] = bool(
        training["minute_stateful_proximal_allocator"]
    )
    training["minute_proximal_cost_multiplier"] = float(
        training["minute_proximal_cost_multiplier"]
    )
    if (
        not math.isfinite(training["minute_proximal_cost_multiplier"])
        or training["minute_proximal_cost_multiplier"] < 0.0
    ):
        raise ValueError(
            "training.minute_proximal_cost_multiplier must be finite and nonnegative"
        )
    training["minute_cpu_cache_gb"] = max(0.0, float(training["minute_cpu_cache_gb"]))
    training["minute_data_workers"] = max(1, int(training["minute_data_workers"]))
    training["day_trade_event_compression"] = bool(
        training["day_trade_event_compression"]
    )
    training["day_trade_sparse_events"] = bool(training["day_trade_sparse_events"])
    day_trade_sparse_event_slots = int(training["day_trade_sparse_event_slots"])
    if (
        day_trade_sparse_event_slots <= 0
        or day_trade_sparse_event_slots & (day_trade_sparse_event_slots - 1)
    ):
        raise ValueError(
            "training.day_trade_sparse_event_slots must be a positive power of two"
        )
    training["day_trade_sparse_event_slots"] = day_trade_sparse_event_slots
    tw_compile_rows = training["tw_continuous_compile_chunk_rows"]
    tw_gradient_rows = training["tw_continuous_gradient_horizon_rows"]
    if (
        tw_compile_rows > 0
        and tw_gradient_rows > 0
        and tw_gradient_rows % tw_compile_rows != 0
    ):
        raise ValueError(
            "training.tw_continuous_gradient_horizon_rows must be zero or "
            "an exact multiple of tw_continuous_compile_chunk_rows"
        )
    training["early_stopping_reference_epochs"] = int(training["early_stopping_reference_epochs"])
    if training["early_stopping_reference_epochs"] < 0:
        raise ValueError("training.early_stopping_reference_epochs must be nonnegative")
    training["best_checkpoint_max_epoch"] = max(
        0, int(training["best_checkpoint_max_epoch"])
    )
    save_best_val_artifacts = bool(training["save_best_val_artifacts"])
    training["save_best_val_artifacts"] = save_best_val_artifacts
    training["save_best_val_fold_artifacts"] = (
        bool(training["save_best_val_fold_artifacts"]) and save_best_val_artifacts
    )
    training["save_best_val_fold_plots"] = (
        bool(training["save_best_val_fold_plots"])
        and training["save_best_val_fold_artifacts"]
    )
    postprocess_split = str(training["postprocess_benchmark_split"]).strip().lower()
    if postprocess_split not in {"train", "val", "test"}:
        raise ValueError(
            "training.postprocess_benchmark_split must be one of: train, val, test"
        )
    training["postprocess_benchmark_split"] = postprocess_split
    postprocess_metric = (
        str(training["postprocess_benchmark_rank_metric"]).strip().lower()
    )
    metric_aliases = {
        "sharp": "sharpe",
        "cum_return": "cumulative_return",
        "return": "cumulative_return",
        "returns": "cumulative_return",
        "total_return": "cumulative_return",
        "total_returns": "cumulative_return",
    }
    postprocess_metric = metric_aliases.get(postprocess_metric, postprocess_metric)
    valid_postprocess_metrics = {
        "sharpe",
        "sortino",
        "calmar",
        "cumulative_return",
        "annualized_return",
        "cagr",
        "daily_hit_rate",
        "excess_return_vs_benchmark",
        "max_drawdown",
        "turnover",
    }
    if postprocess_metric not in valid_postprocess_metrics:
        raise ValueError(
            "training.postprocess_benchmark_rank_metric must be one of "
            f"{sorted(valid_postprocess_metrics)}, got {postprocess_metric!r}"
        )
    training["postprocess_benchmark_rank_metric"] = postprocess_metric
    plot_metrics: list[str] = []
    for raw_metric in str(training["postprocess_benchmark_plot_metrics"]).split(","):
        metric = metric_aliases.get(
            raw_metric.strip().lower().replace("-", "_"),
            raw_metric.strip().lower().replace("-", "_"),
        )
        if not metric:
            continue
        if metric not in valid_postprocess_metrics:
            raise ValueError(
                "training.postprocess_benchmark_plot_metrics must contain only "
                f"{sorted(valid_postprocess_metrics)}, got {metric!r}"
            )
        if metric not in plot_metrics:
            plot_metrics.append(metric)
    if postprocess_metric not in plot_metrics:
        plot_metrics.insert(0, postprocess_metric)
    training["postprocess_benchmark_plot_metrics"] = ",".join(plot_metrics)
    training["postprocess_benchmark_plot_top_n"] = max(
        1, int(training["postprocess_benchmark_plot_top_n"])
    )
    training["postprocess_benchmark_max_rows"] = max(
        0, int(training["postprocess_benchmark_max_rows"])
    )

    # Model-specific blocks.
    legacy_hidden_dim = training.get("hidden_dim", MISSING)
    legacy_hidden_layers = training.get("hidden_layers", MISSING)
    legacy_embedding_dim = training.get("embedding_dim", MISSING)
    legacy_transformer_layers = training.get("transformer_layers", MISSING)
    legacy_transformer_heads = training.get("transformer_heads", MISSING)
    legacy_transformer_ffn_dim = training.get("transformer_ffn_dim", MISSING)
    legacy_transformer_use_cls_token = training.get(
        "transformer_use_cls_token", MISSING
    )
    legacy_dropout = training.get("dropout", MISSING)

    mlp = training.setdefault("mlp", {})
    _set_legacy_alias_defaults(
        mlp,
        {
            "hidden_dim": legacy_hidden_dim,
            "hidden_layers": legacy_hidden_layers,
            "embedding_dim": legacy_embedding_dim,
            "dropout": legacy_dropout,
        },
    )
    _set_dataclass_defaults(mlp, MLPModelConfig)

    ft_transformer = training.setdefault("ft_transformer", {})
    _set_legacy_alias_defaults(
        ft_transformer,
        {
            "d_token": legacy_embedding_dim,
            "n_layers": legacy_transformer_layers,
            "n_heads": legacy_transformer_heads,
            "ffn_dim": legacy_transformer_ffn_dim,
            "dropout": legacy_dropout,
            "use_cls_token": legacy_transformer_use_cls_token,
        },
    )
    _set_dataclass_defaults(ft_transformer, FTTransformerModelConfig)

    tabular_resnet = training.setdefault("tabular_resnet", {})
    _set_legacy_alias_defaults(
        tabular_resnet,
        {
            "embedding_dim": (
                max(64, int(legacy_embedding_dim))
                if legacy_embedding_dim is not MISSING
                else MISSING
            ),
            "hidden_dim": max(128, int(legacy_hidden_dim))
            if legacy_hidden_dim is not MISSING
            else MISSING,
            "dropout": legacy_dropout,
        },
    )
    _set_dataclass_defaults(tabular_resnet, TabularResNetModelConfig)

    multi_stock_tcn = training.setdefault("multi_stock_tcn", {})
    _set_legacy_alias_defaults(
        multi_stock_tcn,
        {
            "hidden_channels": (
                max(32, int(legacy_embedding_dim))
                if legacy_embedding_dim is not MISSING
                else MISSING
            ),
            "embedding_dim": (
                max(32, int(legacy_embedding_dim))
                if legacy_embedding_dim is not MISSING
                else MISSING
            ),
            "head_hidden_dim": (
                max(64, int(legacy_embedding_dim))
                if legacy_embedding_dim is not MISSING
                else MISSING
            ),
            "dropout": legacy_dropout,
        },
    )
    _set_dataclass_defaults(multi_stock_tcn, MultiStockTCNModelConfig)

    efficient_tcn_tabular_set_portfolio = training.setdefault(
        "efficient_tcn_tabular_set_portfolio", {}
    )
    _set_legacy_alias_defaults(
        efficient_tcn_tabular_set_portfolio,
        {"dropout": legacy_dropout},
    )
    _set_dataclass_defaults(
        efficient_tcn_tabular_set_portfolio,
        EfficientTCNTabularSetPortfolioModelConfig,
    )

    latent_factor_market_token_portfolio = training.setdefault(
        "latent_factor_market_token_portfolio", {}
    )
    _set_legacy_alias_defaults(
        latent_factor_market_token_portfolio,
        {"dropout": legacy_dropout},
    )
    _set_dataclass_defaults(
        latent_factor_market_token_portfolio,
        LatentFactorMarketTokenPortfolioModelConfig,
    )

    low_rank_market_transformer_portfolio = training.setdefault(
        "low_rank_market_transformer_portfolio", {}
    )
    _set_legacy_alias_defaults(
        low_rank_market_transformer_portfolio,
        {"temporal_dropout": legacy_dropout, "dropout": legacy_dropout},
    )
    _set_dataclass_defaults(
        low_rank_market_transformer_portfolio,
        LowRankMarketTransformerPortfolioModelConfig,
    )

    financial_transformer_overrides = deepcopy(
        training.get("financial_transformer", {})
    )
    executable_portfolio_transformer_overrides = deepcopy(
        training.get("executable_portfolio_transformer", {})
    )

    transformer_base_portfolio = training.setdefault("transformer_base_portfolio", {})
    _set_legacy_alias_defaults(transformer_base_portfolio, {"dropout": legacy_dropout})
    _set_dataclass_defaults(
        transformer_base_portfolio, TransformerBasePortfolioModelConfig
    )
    transformer_base_portfolio["portfolio_output_mode"] = (
        normalize_portfolio_output_mode(
            transformer_base_portfolio.get("portfolio_output_mode")
        )
    )
    futures_action_mode = (
        str(transformer_base_portfolio["futures_action_mode"])
        .strip()
        .lower()
        .replace("-", "_")
    )
    if futures_action_mode not in {"independent", "directional_allocation"}:
        raise ValueError(
            "training.transformer_base_portfolio.futures_action_mode must be "
            "one of: independent, directional_allocation"
        )
    transformer_base_portfolio["futures_action_mode"] = futures_action_mode
    futures_exposure_activation = (
        str(transformer_base_portfolio["futures_exposure_activation"])
        .strip()
        .lower()
        .replace("-", "_")
    )
    if futures_exposure_activation not in {"tanh", "softsign"}:
        raise ValueError(
            "training.transformer_base_portfolio."
            "futures_exposure_activation must be one of: tanh, softsign"
        )
    transformer_base_portfolio["futures_exposure_activation"] = (
        futures_exposure_activation
    )
    futures_allocation_logit_scale = float(
        transformer_base_portfolio["futures_allocation_logit_scale"]
    )
    if not math.isfinite(futures_allocation_logit_scale) or (
        futures_allocation_logit_scale < 0.0
    ):
        raise ValueError(
            "training.transformer_base_portfolio."
            "futures_allocation_logit_scale must be finite and non-negative"
        )
    transformer_base_portfolio["futures_allocation_logit_scale"] = (
        futures_allocation_logit_scale
    )
    futures_allocation_temperature = float(
        transformer_base_portfolio["futures_allocation_temperature"]
    )
    if not math.isfinite(futures_allocation_temperature) or (
        futures_allocation_temperature <= 0.0
    ):
        raise ValueError(
            "training.transformer_base_portfolio."
            "futures_allocation_temperature must be finite and positive"
        )
    transformer_base_portfolio["futures_allocation_temperature"] = (
        futures_allocation_temperature
    )
    transformer_base_portfolio["categorical_feature_names"] = _normalize_string_list(
        transformer_base_portfolio.get("categorical_feature_names"),
        field_name="training.transformer_base_portfolio.categorical_feature_names",
    )
    transformer_base_portfolio["temporal_basis_families"] = _normalize_string_list(
        transformer_base_portfolio.get("temporal_basis_families"),
        field_name="training.transformer_base_portfolio.temporal_basis_families",
    )
    transformer_base_portfolio["temporal_basis_disabled_families"] = (
        _normalize_string_list(
            transformer_base_portfolio.get("temporal_basis_disabled_families"),
            field_name=(
                "training.transformer_base_portfolio."
                "temporal_basis_disabled_families"
            ),
        )
    )
    unexpected_disabled_families = set(
        transformer_base_portfolio["temporal_basis_disabled_families"]
    ).difference(transformer_base_portfolio["temporal_basis_families"])
    if unexpected_disabled_families:
        raise ValueError(
            "training.transformer_base_portfolio."
            "temporal_basis_disabled_families must be enabled families: "
            f"{sorted(unexpected_disabled_families)}"
        )
    transformer_base_portfolio["temporal_basis_components"] = max(
        1, int(transformer_base_portfolio["temporal_basis_components"])
    )
    transformer_base_portfolio["temporal_basis_components_by_family"] = (
        _normalize_temporal_basis_component_map(
            transformer_base_portfolio.get(
                "temporal_basis_components_by_family"
            ),
            field_name=(
                "training.transformer_base_portfolio."
                "temporal_basis_components_by_family"
            ),
        )
    )
    temporal_basis_novelty_threshold = float(
        transformer_base_portfolio["temporal_basis_novelty_threshold"]
    )
    if not math.isfinite(temporal_basis_novelty_threshold) or not (
        0.0 <= temporal_basis_novelty_threshold < 1.0
    ):
        raise ValueError(
            "training.transformer_base_portfolio."
            "temporal_basis_novelty_threshold must be finite and in [0, 1)"
        )
    transformer_base_portfolio["temporal_basis_novelty_threshold"] = (
        temporal_basis_novelty_threshold
    )
    transformer_base_portfolio["temporal_basis_input"] = (
        _normalize_temporal_basis_input(
            transformer_base_portfolio["temporal_basis_input"]
        )
    )
    transformer_base_portfolio["categorical_embedding_dim"] = max(
        1, int(transformer_base_portfolio["categorical_embedding_dim"])
    )
    transformer_base_portfolio["categorical_embedding_cardinality"] = max(
        2, int(transformer_base_portfolio["categorical_embedding_cardinality"])
    )

    # Financial Transformer extends the market-specific Transformer Base
    # settings. Its YAML section only needs to declare Candle Encoder overrides.
    financial_transformer = _deep_merge_config(
        deepcopy(transformer_base_portfolio),
        financial_transformer_overrides,
    )
    training["financial_transformer"] = financial_transformer
    _set_legacy_alias_defaults(financial_transformer, {"dropout": legacy_dropout})
    _set_dataclass_defaults(financial_transformer, FinancialTransformerModelConfig)
    financial_transformer["portfolio_output_mode"] = normalize_portfolio_output_mode(
        financial_transformer.get("portfolio_output_mode")
    )
    financial_transformer["categorical_feature_names"] = _normalize_string_list(
        financial_transformer.get("categorical_feature_names"),
        field_name="training.financial_transformer.categorical_feature_names",
    )
    financial_transformer["temporal_basis_families"] = _normalize_string_list(
        financial_transformer.get("temporal_basis_families"),
        field_name="training.financial_transformer.temporal_basis_families",
    )
    financial_transformer["temporal_basis_disabled_families"] = (
        _normalize_string_list(
            financial_transformer.get("temporal_basis_disabled_families"),
            field_name=(
                "training.financial_transformer."
                "temporal_basis_disabled_families"
            ),
        )
    )
    unexpected_disabled_families = set(
        financial_transformer["temporal_basis_disabled_families"]
    ).difference(financial_transformer["temporal_basis_families"])
    if unexpected_disabled_families:
        raise ValueError(
            "training.financial_transformer.temporal_basis_disabled_families "
            "must be enabled families: "
            f"{sorted(unexpected_disabled_families)}"
        )
    financial_transformer["temporal_basis_components"] = max(
        1, int(financial_transformer["temporal_basis_components"])
    )
    financial_transformer["temporal_basis_components_by_family"] = (
        _normalize_temporal_basis_component_map(
            financial_transformer.get("temporal_basis_components_by_family"),
            field_name=(
                "training.financial_transformer."
                "temporal_basis_components_by_family"
            ),
        )
    )
    financial_temporal_basis_novelty_threshold = float(
        financial_transformer["temporal_basis_novelty_threshold"]
    )
    if not math.isfinite(financial_temporal_basis_novelty_threshold) or not (
        0.0 <= financial_temporal_basis_novelty_threshold < 1.0
    ):
        raise ValueError(
            "training.financial_transformer.temporal_basis_novelty_threshold "
            "must be finite and in [0, 1)"
        )
    financial_transformer["temporal_basis_novelty_threshold"] = (
        financial_temporal_basis_novelty_threshold
    )
    financial_transformer["temporal_basis_input"] = _normalize_temporal_basis_input(
        financial_transformer["temporal_basis_input"]
    )
    financial_transformer["temporal_basis_algebraic_contraction"] = bool(
        financial_transformer["temporal_basis_algebraic_contraction"]
    )
    financial_transformer["temporal_basis_fp32_contraction"] = bool(
        financial_transformer["temporal_basis_fp32_contraction"]
    )
    financial_transformer["temporal_blocks_fp32"] = bool(
        financial_transformer["temporal_blocks_fp32"]
    )
    financial_transformer["candle_projection_fp32"] = bool(
        financial_transformer["candle_projection_fp32"]
    )
    financial_transformer["factorized_compact_projection"] = bool(
        financial_transformer["factorized_compact_projection"]
    )
    financial_transformer["factorized_sparse_projection"] = bool(
        financial_transformer["factorized_sparse_projection"]
    )
    financial_transformer["factorized_sparse_cache_bytes"] = int(
        financial_transformer["factorized_sparse_cache_bytes"]
    )
    if financial_transformer["factorized_sparse_cache_bytes"] < 1:
        raise ValueError("factorized_sparse_cache_bytes must be positive")
    financial_transformer["factorized_compact_stream_chunk_bytes"] = int(
        financial_transformer["factorized_compact_stream_chunk_bytes"]
    )
    if financial_transformer["factorized_compact_stream_chunk_bytes"] < 0:
        raise ValueError("factorized_compact_stream_chunk_bytes must be nonnegative")
    financial_transformer["portfolio_blocks_fp32"] = bool(
        financial_transformer["portfolio_blocks_fp32"]
    )
    risk_calibration = str(financial_transformer["portfolio_risk_calibration"]).strip().lower()
    if risk_calibration not in {"off", "constant", "linear"}:
        raise ValueError("portfolio_risk_calibration must be off, constant or linear")
    if risk_calibration != "off" and financial_transformer["portfolio_output_mode"] != "score_entmax_scale_separated_cash":
        raise ValueError("risk calibration requires score_entmax_scale_separated_cash")
    financial_transformer["portfolio_risk_calibration"] = risk_calibration
    financial_transformer["factorized_frozen_encoder_cache_bytes"] = int(
        financial_transformer["factorized_frozen_encoder_cache_bytes"])
    if financial_transformer["factorized_frozen_encoder_cache_bytes"] < 0:
        raise ValueError("factorized_frozen_encoder_cache_bytes must be nonnegative")
    financial_transformer["causal_feature_rms_normalization"] = bool(
        financial_transformer["causal_feature_rms_normalization"]
    )
    financial_transformer["causal_feature_window_rms_normalization"] = bool(
        financial_transformer["causal_feature_window_rms_normalization"]
    )
    if financial_transformer["causal_feature_window_rms_normalization"] and (
        not financial_transformer["causal_feature_rms_normalization"]
        or financial_transformer["temporal_basis_input"] != "input_features"
        or not financial_transformer["temporal_basis_families"]
        or int(financial_transformer["daily_context_layers"]) > 0
    ):
        raise ValueError(
            "training.financial_transformer.causal_feature_window_rms_normalization "
            "requires train-only active mask, input_features temporal basis, "
            "and no daily context encoder"
        )
    financial_transformer["causal_feature_min_active_dates"] = max(
        1, int(financial_transformer["causal_feature_min_active_dates"])
    )
    causal_feature_scale_epsilon = float(
        financial_transformer["causal_feature_scale_epsilon"]
    )
    if (
        not math.isfinite(causal_feature_scale_epsilon)
        or causal_feature_scale_epsilon <= 0.0
    ):
        raise ValueError(
            "training.financial_transformer."
            "causal_feature_scale_epsilon must be finite and positive"
        )
    financial_transformer["causal_feature_scale_epsilon"] = (
        causal_feature_scale_epsilon
    )
    _normalize_causal_feature_compression(
        financial_transformer, section="training.financial_transformer"
    )
    financial_transformer["feature_bottleneck_dim"] = max(
        0, int(financial_transformer["feature_bottleneck_dim"])
    )
    for name in ("feature_svd_components", "feature_svd_analysis_components",
                 "feature_svd_oversampling", "feature_svd_power_iterations", "feature_svd_seed"):
        financial_transformer[name] = int(financial_transformer[name])
    if (financial_transformer["feature_svd_components"] < 0
            or financial_transformer["feature_svd_oversampling"] < 0
            or financial_transformer["feature_svd_power_iterations"] < 0
            or financial_transformer["feature_svd_analysis_components"] < max(
                1, financial_transformer["feature_svd_components"])):
        raise ValueError("training.financial_transformer feature_svd dimensions/iterations are invalid")
    if financial_transformer["feature_svd_components"] and (
            not financial_transformer["causal_feature_rms_normalization"]
            or financial_transformer["causal_feature_window_rms_normalization"]
            or financial_transformer["feature_bottleneck_dim"]
            or financial_transformer["temporal_basis_families"]
            or financial_transformer["categorical_feature_names"]
            or financial_transformer["causal_feature_compression"] != "none"
            or int(financial_transformer["daily_context_layers"]) > 0):
        raise ValueError("feature_svd requires plain continuous train-only RMS inputs, no temporal bank or learned bottleneck")
    financial_transformer["categorical_embedding_dim"] = max(
        1, int(financial_transformer["categorical_embedding_dim"])
    )
    financial_transformer["categorical_embedding_cardinality"] = max(
        2, int(financial_transformer["categorical_embedding_cardinality"])
    )
    financial_transformer["daily_context_lookback"] = max(
        1, int(financial_transformer["daily_context_lookback"])
    )
    financial_transformer["daily_context_layers"] = max(
        0, int(financial_transformer["daily_context_layers"])
    )
    daily_context_pooling = (
        str(financial_transformer["daily_context_pooling"])
        .strip()
        .lower()
        .replace("-", "_")
    )
    if daily_context_pooling not in {"last", "mean", "attention"}:
        raise ValueError(
            "training.financial_transformer.daily_context_pooling must be "
            "one of: last, mean, attention"
        )
    financial_transformer["daily_context_pooling"] = daily_context_pooling

    # The executable policy inherits the complete Financial Transformer
    # contract, then adds only its execution-context adapter.  Keeping this as
    # a separate section gives it an independent checkpoint fingerprint and
    # prevents an old Financial Transformer optimizer from being resumed.
    executable_portfolio_transformer = _deep_merge_config(
        deepcopy(financial_transformer),
        executable_portfolio_transformer_overrides,
    )
    # The executable model has a distinct forward path. Do not inherit the
    # Financial Transformer-only window transform implicitly.
    if "causal_feature_window_rms_normalization" not in executable_portfolio_transformer_overrides:
        executable_portfolio_transformer["causal_feature_window_rms_normalization"] = False
    training["executable_portfolio_transformer"] = (
        executable_portfolio_transformer
    )
    _set_dataclass_defaults(
        executable_portfolio_transformer,
        ExecutablePortfolioTransformerModelConfig,
    )
    executable_portfolio_transformer["portfolio_output_mode"] = (
        normalize_portfolio_output_mode(
            executable_portfolio_transformer.get("portfolio_output_mode")
        )
    )
    executable_portfolio_transformer["categorical_feature_names"] = (
        _normalize_string_list(
            executable_portfolio_transformer.get("categorical_feature_names"),
            field_name=(
                "training.executable_portfolio_transformer."
                "categorical_feature_names"
            ),
        )
    )
    executable_portfolio_transformer["temporal_basis_families"] = (
        _normalize_string_list(
            executable_portfolio_transformer.get("temporal_basis_families"),
            field_name=(
                "training.executable_portfolio_transformer."
                "temporal_basis_families"
            ),
        )
    )
    executable_portfolio_transformer["temporal_basis_disabled_families"] = (
        _normalize_string_list(
            executable_portfolio_transformer.get(
                "temporal_basis_disabled_families"
            ),
            field_name=(
                "training.executable_portfolio_transformer."
                "temporal_basis_disabled_families"
            ),
        )
    )
    unexpected_disabled_families = set(
        executable_portfolio_transformer["temporal_basis_disabled_families"]
    ).difference(executable_portfolio_transformer["temporal_basis_families"])
    if unexpected_disabled_families:
        raise ValueError(
            "training.executable_portfolio_transformer."
            "temporal_basis_disabled_families must be enabled families: "
            f"{sorted(unexpected_disabled_families)}"
        )
    executable_portfolio_transformer["temporal_basis_components"] = max(
        1,
        int(executable_portfolio_transformer["temporal_basis_components"]),
    )
    executable_portfolio_transformer["temporal_basis_components_by_family"] = (
        _normalize_temporal_basis_component_map(
            executable_portfolio_transformer.get(
                "temporal_basis_components_by_family"
            ),
            field_name=(
                "training.executable_portfolio_transformer."
                "temporal_basis_components_by_family"
            ),
        )
    )
    executable_novelty_threshold = float(
        executable_portfolio_transformer["temporal_basis_novelty_threshold"]
    )
    if not math.isfinite(executable_novelty_threshold) or not (
        0.0 <= executable_novelty_threshold < 1.0
    ):
        raise ValueError(
            "training.executable_portfolio_transformer."
            "temporal_basis_novelty_threshold must be finite and in [0, 1)"
        )
    executable_portfolio_transformer["temporal_basis_novelty_threshold"] = (
        executable_novelty_threshold
    )
    executable_portfolio_transformer["temporal_basis_input"] = (
        _normalize_temporal_basis_input(
            executable_portfolio_transformer["temporal_basis_input"]
        )
    )
    executable_portfolio_transformer["temporal_basis_algebraic_contraction"] = bool(
        executable_portfolio_transformer[
            "temporal_basis_algebraic_contraction"
        ]
    )
    executable_portfolio_transformer["causal_feature_rms_normalization"] = bool(
        executable_portfolio_transformer["causal_feature_rms_normalization"]
    )
    executable_portfolio_transformer["causal_feature_window_rms_normalization"] = bool(
        executable_portfolio_transformer["causal_feature_window_rms_normalization"]
    )
    if executable_portfolio_transformer["causal_feature_window_rms_normalization"]:
        raise ValueError(
            "training.executable_portfolio_transformer does not support "
            "per-window RMS for its execution-context path"
        )
    executable_portfolio_transformer["causal_feature_min_active_dates"] = max(
        1,
        int(
            executable_portfolio_transformer[
                "causal_feature_min_active_dates"
            ]
        ),
    )
    executable_causal_epsilon = float(
        executable_portfolio_transformer["causal_feature_scale_epsilon"]
    )
    if (
        not math.isfinite(executable_causal_epsilon)
        or executable_causal_epsilon <= 0.0
    ):
        raise ValueError(
            "training.executable_portfolio_transformer."
            "causal_feature_scale_epsilon must be finite and positive"
        )
    executable_portfolio_transformer["causal_feature_scale_epsilon"] = (
        executable_causal_epsilon
    )
    _normalize_causal_feature_compression(
        executable_portfolio_transformer,
        section="training.executable_portfolio_transformer",
    )
    executable_portfolio_transformer["feature_bottleneck_dim"] = max(
        0, int(executable_portfolio_transformer["feature_bottleneck_dim"])
    )
    executable_portfolio_transformer["categorical_embedding_dim"] = max(
        1,
        int(executable_portfolio_transformer["categorical_embedding_dim"]),
    )
    executable_portfolio_transformer["categorical_embedding_cardinality"] = max(
        2,
        int(
            executable_portfolio_transformer[
                "categorical_embedding_cardinality"
            ]
        ),
    )
    executable_portfolio_transformer["daily_context_lookback"] = max(
        1,
        int(executable_portfolio_transformer["daily_context_lookback"]),
    )
    executable_portfolio_transformer["daily_context_layers"] = max(
        0,
        int(executable_portfolio_transformer["daily_context_layers"]),
    )
    executable_daily_pooling = (
        str(executable_portfolio_transformer["daily_context_pooling"])
        .strip()
        .lower()
        .replace("-", "_")
    )
    if executable_daily_pooling not in {"last", "mean", "attention"}:
        raise ValueError(
            "training.executable_portfolio_transformer.daily_context_pooling "
            "must be one of: last, mean, attention"
        )
    executable_portfolio_transformer["daily_context_pooling"] = (
        executable_daily_pooling
    )
    executable_portfolio_transformer["execution_context_hidden_dim"] = max(
        1,
        int(executable_portfolio_transformer["execution_context_hidden_dim"]),
    )
    executable_portfolio_transformer["execution_context_schema_version"] = int(
        executable_portfolio_transformer["execution_context_schema_version"]
    )
    if executable_portfolio_transformer["execution_context_schema_version"] != 2:
        raise ValueError(
            "training.executable_portfolio_transformer."
            "execution_context_schema_version must be 2"
        )

    gradient_boosted_portfolio_transformer = training.setdefault(
        "gradient_boosted_portfolio_transformer", {}
    )
    gradient_defaults = _dataclass_default_values(
        GradientBoostedPortfolioTransformerConfig
    )
    _set_legacy_alias_defaults(
        gradient_boosted_portfolio_transformer,
        {"dropout": legacy_dropout},
    )
    _set_dataclass_defaults(
        gradient_boosted_portfolio_transformer,
        GradientBoostedPortfolioTransformerConfig,
    )
    raw_stage_eta = gradient_boosted_portfolio_transformer["stage_eta"]
    if isinstance(raw_stage_eta, str):
        stage_eta = [
            float(item.strip()) for item in raw_stage_eta.split(",") if item.strip()
        ]
    else:
        stage_eta = [
            float(item) for item in (raw_stage_eta or gradient_defaults["stage_eta"])
        ]
    gradient_boosted_portfolio_transformer["stage_eta"] = stage_eta or deepcopy(
        gradient_defaults["stage_eta"]
    )
    gradient_boosted_portfolio_transformer["portfolio_output_mode"] = (
        normalize_portfolio_output_mode(
            gradient_boosted_portfolio_transformer.get("portfolio_output_mode")
        )
    )

    bottleneck_portfolio_autoencoder = training.setdefault(
        "bottleneck_portfolio_autoencoder", {}
    )
    _set_legacy_alias_defaults(
        bottleneck_portfolio_autoencoder,
        {"dropout": legacy_dropout},
    )
    _set_dataclass_defaults(
        bottleneck_portfolio_autoencoder,
        BottleneckPortfolioAutoencoderConfig,
    )

    tcn_hybrid_tabular_resnet = training.setdefault("tcn_hybrid_tabular_resnet", {})
    _set_legacy_alias_defaults(
        tcn_hybrid_tabular_resnet,
        {
            "embedding_dim": (
                max(64, int(legacy_embedding_dim))
                if legacy_embedding_dim is not MISSING
                else MISSING
            ),
            "encoder_hidden_dim": (
                max(128, int(legacy_hidden_dim))
                if legacy_hidden_dim is not MISSING
                else MISSING
            ),
            "dropout": legacy_dropout,
        },
    )
    _set_dataclass_defaults(
        tcn_hybrid_tabular_resnet, TCNHybridTabularResNetModelConfig
    )

    temporal_tabular_resnet = training.setdefault("temporal_tabular_resnet", {})
    _set_legacy_alias_defaults(
        temporal_tabular_resnet,
        {
            "temporal_hidden_dim": (
                max(64, int(legacy_embedding_dim))
                if legacy_embedding_dim is not MISSING
                else MISSING
            ),
            "temporal_dropout": legacy_dropout,
            "embedding_dim": (
                max(64, int(legacy_embedding_dim))
                if legacy_embedding_dim is not MISSING
                else MISSING
            ),
            "hidden_dim": max(128, int(legacy_hidden_dim))
            if legacy_hidden_dim is not MISSING
            else MISSING,
            "dropout": legacy_dropout,
        },
    )
    _set_dataclass_defaults(temporal_tabular_resnet, TemporalTabularResNetModelConfig)

    cross_sectional_temporal_portfolio_model = training.setdefault(
        "cross_sectional_temporal_portfolio_model", {}
    )
    _set_legacy_alias_defaults(
        cross_sectional_temporal_portfolio_model,
        {"dropout": legacy_dropout},
    )
    _set_dataclass_defaults(
        cross_sectional_temporal_portfolio_model,
        CrossSectionalTemporalPortfolioModelConfig,
    )

    multitask_loss = training.setdefault("multitask_loss", {})
    _set_dataclass_defaults(multitask_loss, MultitaskLossConfig)

    factor_generalization_loss = training.setdefault("factor_generalization_loss", {})
    _set_dataclass_defaults(factor_generalization_loss, FactorGeneralizationLossConfig)

    portfolio_autoencoder_loss = training.setdefault("portfolio_autoencoder_loss", {})
    _set_dataclass_defaults(portfolio_autoencoder_loss, PortfolioAutoencoderLossConfig)

    lightgbm = training.setdefault("lightgbm", {})
    _set_dataclass_defaults(lightgbm, LightGBMModelConfig)

    xgboost = training.setdefault("xgboost", {})
    _set_dataclass_defaults(xgboost, XGBoostModelConfig)

    classical = training.setdefault("classical", {})
    _set_dataclass_defaults(classical, ClassicalModelConfig)

    # Remove legacy flat model keys from normalized payload.
    training.pop("hidden_dim", None)
    training.pop("hidden_layers", None)
    training.pop("embedding_dim", None)
    training.pop("transformer_layers", None)
    training.pop("transformer_heads", None)
    training.pop("transformer_ffn_dim", None)
    training.pop("transformer_use_cls_token", None)
    training.pop("dropout", None)

    evaluation = raw.setdefault("evaluation", {})
    _set_dataclass_defaults(evaluation, EvaluationConfig)

    data = raw.setdefault("data", {})

    trading = raw.setdefault("trading", {})

    # Effective legacy migration: data.tw_limit_up_down_guard=true selects the
    # canonical TW limit-guard tradability mode.
    legacy_tw_guard = bool(data.pop("tw_limit_up_down_guard", False))

    raw_tradable_mode = data.get("tradable_mode", None)
    raw_buy_mode = data.pop("buy_tradable_mode", None)
    raw_sell_mode = data.pop("sell_tradable_mode", None)

    if raw_tradable_mode is not None:
        data["tradable_mode"] = raw_tradable_mode
    elif raw_buy_mode is not None and raw_sell_mode is not None:
        buy_mode_normalized = str(raw_buy_mode).strip().lower()
        sell_mode_normalized = str(raw_sell_mode).strip().lower()
        if buy_mode_normalized != sell_mode_normalized:
            raise ValueError(
                "data.buy_tradable_mode and data.sell_tradable_mode must be identical; "
                f"got {raw_buy_mode!r} and {raw_sell_mode!r}"
            )
        data["tradable_mode"] = buy_mode_normalized
    elif raw_buy_mode is not None:
        data["tradable_mode"] = raw_buy_mode
    elif raw_sell_mode is not None:
        data["tradable_mode"] = raw_sell_mode
    elif legacy_tw_guard:
        data["tradable_mode"] = "tw_limit_guard"
    else:
        data["tradable_mode"] = "tradable"
    _set_dataclass_defaults(data, DataConfig)

    valid_tradable_modes = {"tradable", "tw_limit_guard"}
    mode = str(data["tradable_mode"]).strip().lower()
    if mode not in valid_tradable_modes:
        raise ValueError(
            f"data.tradable_mode must be one of {sorted(valid_tradable_modes)}, got {data['tradable_mode']!r}"
        )
    data["tradable_mode"] = mode
    trading_volume_policy = str(data["trading_volume_policy"]).strip().lower()
    valid_volume_policies = {"auto", "required", "optional"}
    if trading_volume_policy not in valid_volume_policies:
        raise ValueError(
            "data.trading_volume_policy must be one of "
            f"{sorted(valid_volume_policies)}, got {data['trading_volume_policy']!r}"
        )
    data["trading_volume_policy"] = trading_volume_policy
    security_filter = str(data["security_filter"]).strip().lower()
    if security_filter in {"", "off", "false"}:
        security_filter = "none"
    valid_security_filters = {"none", "broker_tradable"}
    if security_filter not in valid_security_filters:
        raise ValueError(
            "data.security_filter must be one of "
            f"{sorted(valid_security_filters)}, got {data['security_filter']!r}"
        )
    data["security_filter"] = security_filter
    panel_backend = str(data["panel_backend"]).strip().lower()
    valid_panel_backends = {
        "auto",
        "polars",
        "polars_lazy",
        "polars_streaming",
        "pyarrow",
    }
    if panel_backend not in valid_panel_backends:
        raise ValueError(
            f"data.panel_backend must be one of {sorted(valid_panel_backends)}, got {data['panel_backend']!r}"
        )
    data["panel_backend"] = panel_backend
    data["panel_load_workers"] = max(0, int(data["panel_load_workers"]))
    data["panel_cache_root"] = str(data["panel_cache_root"] or "").strip()
    data["live_tail_panel_rows"] = max(0, int(data["live_tail_panel_rows"]))
    raw_panel_start_date = data.get("panel_start_date")
    if raw_panel_start_date is None or not str(raw_panel_start_date).strip():
        data["panel_start_date"] = None
    else:
        panel_start_date = str(raw_panel_start_date).strip()
        try:
            parsed_panel_start_date = date.fromisoformat(panel_start_date)
        except ValueError as exc:
            raise ValueError(
                "data.panel_start_date must be an ISO date (YYYY-MM-DD) or null, "
                f"got {raw_panel_start_date!r}"
            ) from exc
        data["panel_start_date"] = parsed_panel_start_date.isoformat()
        expected_first_year = walk_forward.get("expected_first_year")
        if (
            expected_first_year is not None
            and int(expected_first_year) != parsed_panel_start_date.year
            # The opt-in carry clock first builds the immutable full
            # factorized source ABI, then crops to its receipt's common
            # minute horizon. train.py checks the effective year after
            # that adapter; the source start remains explicit here.
            and trading.get("tw_futures_portfolio_decision_time") is None
        ):
            raise ValueError(
                "walk_forward.expected_first_year must match the year of "
                "data.panel_start_date; got "
                f"{expected_first_year!r} and {data['panel_start_date']!r}"
            )
        split_start_year = walk_forward.get("split_start_year")
        if (
            split_start_year is not None
            and int(split_start_year) < parsed_panel_start_date.year
        ):
            raise ValueError(
                "walk_forward.split_start_year cannot precede the panel start year; "
                f"got {split_start_year!r} and {data['panel_start_date']!r}"
            )
    data["use_external_features"] = bool(data["use_external_features"])
    data["external_feature_path"] = str(data["external_feature_path"] or "").strip()
    external_market_symbol_default = _dataclass_default_values(DataConfig)[
        "external_market_symbol"
    ]
    data["external_market_symbol"] = (
        str(data["external_market_symbol"] or external_market_symbol_default).strip()
        or external_market_symbol_default
    )
    data["use_tw_public_features"] = bool(data["use_tw_public_features"])
    data["use_tw_public_rules"] = bool(data["use_tw_public_rules"])
    data["tw_public_feature_path"] = str(data["tw_public_feature_path"] or "").strip()
    data["factorized_feature_manifest"] = str(data["factorized_feature_manifest"] or "").strip()
    data["factorized_transfer_mode"] = str(data["factorized_transfer_mode"]).strip().lower()
    if data["factorized_transfer_mode"] not in {"dense_cpu", "compact_cuda", "compact_cuda_packed", "compact_cuda_cached"}:
        raise ValueError("factorized_transfer_mode must be dense_cpu, compact_cuda, compact_cuda_packed or compact_cuda_cached")
    if data["factorized_transfer_mode"] != "dense_cpu" and not data["factorized_feature_manifest"]:
        raise ValueError("compact CUDA transport requires a factorized feature manifest")
    data["factorized_host_cache_bytes"] = _normalize_optional_positive_int(
        data["factorized_host_cache_bytes"], field_name="data.factorized_host_cache_bytes"
    )
    for path_field in (
        "day_trade_physical_public_feature_path",
        "day_trade_inference_public_feature_path",
    ):
        raw_public_path = data[path_field]
        data[path_field] = (
            None
            if raw_public_path is None or not str(raw_public_path).strip()
            else str(raw_public_path).strip()
        )
    tw_public_market_symbol_default = _dataclass_default_values(DataConfig)[
        "tw_public_market_symbol"
    ]
    data["tw_public_market_symbol"] = (
        str(data["tw_public_market_symbol"] or tw_public_market_symbol_default).strip()
        or tw_public_market_symbol_default
    )
    if data["use_external_features"] and (
        data["use_tw_public_features"] or data["use_tw_public_rules"]
    ):
        raise ValueError(
            "data.use_external_features cannot share one panel join with TW public "
            "features/rules; materialize a single point-in-time external table"
        )
    if data["use_external_features"] and not data["external_feature_path"]:
        raise ValueError(
            "data.use_external_features=true requires data.external_feature_path"
        )
    data["feature_include"] = _normalize_string_list(
        data["feature_include"], field_name="data.feature_include"
    )
    data["day_trade_open_feature"] = bool(data["day_trade_open_feature"])
    data["tw_futures_current_open_feature"] = bool(
        data["tw_futures_current_open_feature"]
    )
    from stockagent.data.tw_futures_portfolio_daily import futures_slot_layout_version
    futures_slot_layout_version(data["tw_futures_portfolio_slot_count"])
    data["tw_futures_portfolio_slot_count"] = int(data["tw_futures_portfolio_slot_count"])
    data["tw_futures_denomination_context_basis"] = str(
        data["tw_futures_denomination_context_basis"]
    ).strip().lower()
    data["tw_futures_require_prior_capacity"] = bool(data["tw_futures_require_prior_capacity"])
    if data["tw_futures_denomination_context_basis"] not in {
        "current_open", "prior_settlement",
    }:
        raise ValueError("futures denomination context must be current_open or prior_settlement")
    if (data["tw_futures_denomination_context_basis"] == "prior_settlement"
            and data["tw_futures_current_open_feature"]):
        raise ValueError("prior-settlement denomination cannot expose current futures OPEN")
    data["tw_futures_expiry_settlement_valuation"] = bool(
        data["tw_futures_expiry_settlement_valuation"]
    )
    carry_guard = float(
        data["tw_futures_carry_valuation_max_abs_simple_return"]
    )
    if not math.isfinite(carry_guard) or not (0.0 <= carry_guard < 1.0):
        raise ValueError(
            "data.tw_futures_carry_valuation_max_abs_simple_return must be "
            "finite in [0,1)"
        )
    data["tw_futures_carry_valuation_max_abs_simple_return"] = carry_guard
    if (
        data["day_trade_open_feature"]
        and DAY_TRADE_OPEN_GAP_FEATURE not in data["feature_include"]
    ):
        data["feature_include"].append(DAY_TRADE_OPEN_GAP_FEATURE)
    forbidden_snapshot_features = [
        feature
        for feature in data["feature_include"]
        if any(
            fnmatch.fnmatchcase(feature, pattern)
            for pattern in FORBIDDEN_SNAPSHOT_ONLY_FEATURE_PATTERNS
        )
    ]
    if forbidden_snapshot_features:
        raise ValueError(
            "data.feature_include contains permanently disabled snapshot-only "
            f"features: {forbidden_snapshot_features}"
        )
    data["feature_exclude"] = _normalize_string_list(
        data["feature_exclude"], field_name="data.feature_exclude"
    )
    data["feature_zero_fill"] = _normalize_string_list(
        data["feature_zero_fill"], field_name="data.feature_zero_fill"
    )
    data["feature_availability_indicators"] = _normalize_string_list(
        data["feature_availability_indicators"],
        field_name="data.feature_availability_indicators",
    )
    data["feature_shift_next_session"] = _normalize_string_list(
        data["feature_shift_next_session"],
        field_name="data.feature_shift_next_session",
    )
    data["crypto_exchange_scope"] = str(
        data["crypto_exchange_scope"] or ""
    ).strip().lower()
    data["crypto_information_scope"] = str(
        data["crypto_information_scope"] or "venue_only"
    ).strip().lower()
    validate_crypto_exchange_scope(
        data, repo_root=Path(__file__).resolve().parents[1]
    )
    data["tw_public_feature_cutoff"] = str(
        data["tw_public_feature_cutoff"]
    ).strip().lower()
    if data["tw_public_feature_cutoff"] not in {"regular_close", "preopen_0900"}:
        raise ValueError(
            "data.tw_public_feature_cutoff must be regular_close or preopen_0900"
        )
    data["allow_same_close_feature_approximation"] = bool(
        data["allow_same_close_feature_approximation"]
    )
    if (
        data["tw_public_feature_cutoff"] == "preopen_0900"
        and data["allow_same_close_feature_approximation"]
    ):
        raise ValueError(
            "preopen_0900 inputs cannot opt into same-close feature approximation"
        )
    plot_backend = str(training["plot_backend"]).strip().lower()
    valid_plot_backends = {"auto", "matplotlib", "rapids_datashader"}
    if plot_backend not in valid_plot_backends:
        raise ValueError(
            f"training.plot_backend must be one of {sorted(valid_plot_backends)}, got {training['plot_backend']!r}"
        )
    training["plot_backend"] = plot_backend
    if (
        bool(training["strict_no_fallback"])
        and bool(training["explain_write_plots"])
        and plot_backend == "auto"
    ):
        raise ValueError(
            "training.plot_backend cannot be 'auto' when strict_no_fallback=true and explain_write_plots=true; "
            "choose 'rapids_datashader' or 'matplotlib' explicitly."
        )
    report_style = str(training["explain_report_style"]).strip().lower()
    if report_style not in {"paper", "standard", "none"}:
        raise ValueError(
            "training.explain_report_style must be one of: paper, standard, none"
        )
    training["explain_report_style"] = report_style
    plot_theme = str(training["explain_plot_theme"]).strip().lower()
    if plot_theme not in {"paper", "standard"}:
        raise ValueError("training.explain_plot_theme must be one of: paper, standard")
    training["explain_plot_theme"] = plot_theme
    shap_mode = str(training["explain_shap_mode"]).strip().lower()
    valid_shap_modes = {
        "score_head_surrogate",
        "surrogate",
        "score_head",
        "off",
        "none",
    }
    if shap_mode not in valid_shap_modes:
        raise ValueError(
            f"training.explain_shap_mode must be one of {sorted(valid_shap_modes)}"
        )
    training["explain_shap_mode"] = shap_mode
    j_lens_intervention_fraction = float(
        training["explain_j_lens_intervention_fraction"]
    )
    if not 0.0 <= j_lens_intervention_fraction <= 1.0:
        raise ValueError(
            "training.explain_j_lens_intervention_fraction must be between 0 and 1"
        )
    training["explain_j_lens_intervention_fraction"] = j_lens_intervention_fraction
    training["explain_case_study_top_k"] = max(
        1, int(training["explain_case_study_top_k"])
    )
    training["explain_ig_batch_size"] = max(0, int(training["explain_ig_batch_size"]))
    training["explain_perturb_batch_size"] = max(
        0, int(training["explain_perturb_batch_size"])
    )
    training["explain_perturb_max_auto_batch_size"] = max(
        1, int(training["explain_perturb_max_auto_batch_size"])
    )
    training["explain_perturb_max_input_elements"] = max(
        1, int(training["explain_perturb_max_input_elements"])
    )
    training["explain_umap_max_points"] = max(
        0, int(training["explain_umap_max_points"])
    )
    training["explain_umap_max_projections"] = max(
        0, int(training["explain_umap_max_projections"])
    )
    training["explain_umap_n_neighbors"] = max(
        2, int(training["explain_umap_n_neighbors"])
    )
    training["explain_umap_min_dist"] = max(
        0.0, float(training["explain_umap_min_dist"])
    )
    training["explain_cross_asset_max_sources"] = max(
        1, int(training["explain_cross_asset_max_sources"])
    )
    training["explain_cross_asset_max_targets"] = max(
        1, int(training["explain_cross_asset_max_targets"])
    )
    training["explain_cross_asset_top_edges"] = max(
        1, int(training["explain_cross_asset_top_edges"])
    )
    training["explain_cross_asset_source_chunk_size"] = max(
        1, int(training["explain_cross_asset_source_chunk_size"])
    )
    training["explain_cross_asset_max_repeated_rows"] = max(
        1, int(training["explain_cross_asset_max_repeated_rows"])
    )
    training["explain_cross_asset_perturb_scale"] = float(
        training["explain_cross_asset_perturb_scale"]
    )
    raw_cross_shocks = training["explain_cross_asset_shocks"]
    if isinstance(raw_cross_shocks, str):
        cross_shocks = [
            value.strip().lower()
            for value in raw_cross_shocks.split(",")
            if value.strip()
        ]
    else:
        cross_shocks = [
            str(value).strip().lower()
            for value in raw_cross_shocks
            if str(value).strip()
        ]
    training["explain_cross_asset_shocks"] = cross_shocks or [
        "zero",
        "momentum",
        "gap",
        "volume",
        "volatility",
        "liquidity",
    ]
    training["explain_cross_asset_attention_capture_rows"] = max(
        1, int(training["explain_cross_asset_attention_capture_rows"])
    )
    graph_backend = str(training["explain_cross_asset_graph_backend"]).strip().lower()
    if graph_backend not in {"auto", "polars", "cugraph"}:
        raise ValueError(
            "training.explain_cross_asset_graph_backend must be one of: auto, polars, cugraph"
        )
    training["explain_cross_asset_graph_backend"] = graph_backend
    training["explain_cross_asset_graph_benchmark_min_edges"] = max(
        0, int(training["explain_cross_asset_graph_benchmark_min_edges"])
    )
    training["explain_cross_asset_graph_explainability"] = bool(
        training["explain_cross_asset_graph_explainability"]
    )
    training["explain_cross_asset_graph_betweenness_max_vertices"] = max(
        0, int(training["explain_cross_asset_graph_betweenness_max_vertices"])
    )
    training["explain_cross_asset_graph_plot_max_nodes"] = max(
        5, int(training["explain_cross_asset_graph_plot_max_nodes"])
    )
    backtest_artifact_compression = (
        str(training["backtest_artifact_compression"]).strip().lower()
    )
    if backtest_artifact_compression not in {"none", "compressed"}:
        raise ValueError(
            "training.backtest_artifact_compression must be one of: none, compressed"
        )
    training["backtest_artifact_compression"] = backtest_artifact_compression
    legacy_gross_leverage = trading.pop("gross_leverage", None)
    legacy_leverage = trading.pop("leverage", None)
    reporting_leverage = trading.get("reporting_leverage")
    legacy_values = [
        (name, value)
        for name, value in (
            ("leverage", legacy_leverage),
            ("gross_leverage", legacy_gross_leverage),
        )
        if value is not None
    ]
    if reporting_leverage is None and legacy_values:
        trading["reporting_leverage"] = legacy_values[0][1]
        reporting_leverage = legacy_values[0][1]
    if reporting_leverage is not None:
        conflicting_aliases = [
            name
            for name, value in legacy_values
            if float(value) != float(reporting_leverage)
        ]
        if conflicting_aliases:
            raise ValueError(
                "trading.reporting_leverage conflicts with legacy alias(es): "
                + ", ".join(conflicting_aliases)
            )
    _set_dataclass_defaults(trading, TradingConfig)
    trading["execution_mode"] = normalize_execution_mode(trading["execution_mode"])
    normalized_phase_model = _normalized_contract_name(training["model_name"])
    if normalized_phase_model in _EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES:
        phase_model_config = training["executable_portfolio_transformer"]
    elif normalized_phase_model in _TW_FINANCIAL_PHASE_HEAD_MODEL_NAMES:
        phase_model_config = training["financial_transformer"]
    else:
        phase_model_config = training["transformer_base_portfolio"]
    direction = str(phase_model_config.get("portfolio_mode", "auto")).lower().replace("-", "_")
    if direction in {"short_only", "shortonly"}:
        if trading["long_only"]:
            raise ValueError("short_only portfolio_mode conflicts with trading.long_only=true")
        if trading["execution_mode"] != "tw_day_trade" or normalized_phase_model not in _TW_PHASE_HEAD_MODEL_NAMES:
            raise ValueError("short_only currently requires a TW day-trade transformer policy")
        if phase_model_config["portfolio_output_mode"] not in {
            "cash_entmax15", "score_entmax_cash", "score_entmax_cash_v2",
        }:
            raise ValueError("short_only requires a score_entmax_cash family output")
    _validate_executable_portfolio_transformer_contract(
        model_name=training["model_name"],
        execution_mode=trading["execution_mode"],
        frequency=trading["frequency"],
        loss_type=training["loss_type"],
        long_only=trading["long_only"],
        min_trade_weight=trading["min_trade_weight"],
        max_turnover_ratio=trading["max_turnover_ratio"],
        max_volume_participation=trading["max_volume_participation"],
        volume_participation_equity=trading["volume_participation_equity"],
        day_trade_unlimited_margin_conversion=trading[
            "tw_day_trade_unlimited_margin_conversion"
        ],
        short_capacity_limit_enabled=trading[
            "tw_short_capacity_limit_enabled"
        ],
        day_trade_minute_execution_root=data[
            "day_trade_minute_execution_root"
        ],
        day_trade_minute_execution_allow_daily_proxy=data[
            "day_trade_minute_execution_allow_daily_proxy"
        ],
        trading_portfolio_activation=trading["portfolio_activation"],
        loss_portfolio_activation=training["loss_portfolio_activation"],
        model_config=training["executable_portfolio_transformer"],
        multitask_config=training["multitask_loss"],
    )
    overnight_missing_policy = str(data["overnight_1325_missing_price_policy"]).strip().lower()
    if overnight_missing_policy not in {"reject", "same_session_close"}:
        raise ValueError("overnight_1325_missing_price_policy must be reject or same_session_close")
    data["overnight_1325_missing_price_policy"] = overnight_missing_policy
    from stockagent.data.tw_overnight import normalize_overnight_decision_time
    overnight_decision_time, _ = normalize_overnight_decision_time(
        data["overnight_decision_time"]
    )
    data["overnight_decision_time"] = overnight_decision_time
    if overnight_missing_policy != "reject" and not trading["tw_overnight_fixed_close_to_open"]:
        raise ValueError("overnight close fallback requires the fixed close-to-open research contract")
    if trading["tw_overnight_fixed_close_to_open"]:
        if trading["execution_mode"] != "tw_overnight" or not data["overnight_1325_root"]:
            raise ValueError("fixed overnight requires tw_overnight and data.overnight_1325_root")
        if data["day_trade_open_feature"] or DAY_TRADE_OPEN_GAP_FEATURE in data["feature_include"]:
            raise ValueError(
                f"{overnight_decision_time} overnight replaces the opening-gap feature; "
                "disable day_trade_open_feature"
            )
        if not trading["long_only"]:
            raise ValueError("fixed overnight v1 is long-only; a borrowed-short contract is required for shorts")
        if phase_model_config["portfolio_output_mode"] != "projection_l1":
            raise ValueError("fixed overnight requires projection_l1 resolved close allocations")
        if trading["tw_day_trade_unlimited_margin_conversion"]:
            raise ValueError("overnight cannot inherit unlimited day-trade margin conversion")
    elif data["overnight_1325_root"]:
        raise ValueError("overnight_1325_root requires the fixed close-to-open contract")
    _validate_tw_phase_mode_contract(
        execution_mode=trading["execution_mode"],
        model_name=training["model_name"],
        loss_type=training["loss_type"],
        model_portfolio_output_mode=phase_model_config["portfolio_output_mode"],
        trading_portfolio_activation=trading["portfolio_activation"],
        loss_portfolio_activation=training["loss_portfolio_activation"],
        return_rank_ic_weight=training["multitask_loss"]["return_rank_ic_weight"],
        direction_weight=training["multitask_loss"]["direction_weight"],
        explain_after_each_fold=training["explain_after_each_fold"],
    )
    _validate_tw_minute_mode_contract(
        execution_mode=trading["execution_mode"],
        frequency=trading["frequency"],
        model_name=training["model_name"],
        loss_type=training["loss_type"],
        long_only=trading["long_only"],
        use_tw_public_rules=data["use_tw_public_rules"],
        tw_public_feature_path=data["tw_public_feature_path"],
        daily_context_panel_meta=data["minute_daily_context_panel_meta"],
        daily_guidance_path=data["minute_daily_guidance_path"],
        portfolio_output_mode=phase_model_config["portfolio_output_mode"],
        gross_exposure=trading["tw_minute_gross_exposure"],
        maximum_name_weight=trading["tw_minute_max_name_weight"],
        outside_cash_logit=trading["tw_minute_outside_cash_logit"],
        first_decision_minute=trading["tw_minute_first_decision_minute"],
        last_entry_minute=trading["tw_minute_last_entry_minute"],
        last_decision_minute=trading["tw_minute_last_decision_minute"],
        force_session_close=trading["tw_minute_force_session_close"],
    )
    _validate_tw_index_futures_mode_contract(
        execution_mode=trading["execution_mode"],
        model_name=training["model_name"],
        loss_type=training["loss_type"],
        return_rank_ic_weight=training["multitask_loss"]["return_rank_ic_weight"],
        direction_weight=training["multitask_loss"]["direction_weight"],
        volatility_regime_weight=training["multitask_loss"]["volatility_regime_weight"],
        concentration_weight=training["multitask_loss"]["concentration_weight"],
    )
    holding_policy = trading["tw_futures_portfolio_holding_policy"]
    decision_time = trading["tw_futures_portfolio_decision_time"]
    entry_clock_path = trading["tw_futures_portfolio_entry_clock_path"]
    source_clock_sha = trading["tw_futures_existing_source_clock_sha256"]
    if source_clock_sha is not None and (
            not isinstance(source_clock_sha, str) or re.fullmatch(r"[0-9a-f]{64}", source_clock_sha) is None
            or decision_time is None or not entry_clock_path):
        raise ValueError("existing-source futures research requires an approved decision-clock manifest SHA-256")
    account_calendar = trading["tw_futures_account_calendar_contract"]
    if account_calendar not in (None, "dated_futures_account_calendar_v1"):
        raise ValueError("unsupported futures account calendar contract")
    tx_report_path = trading["tw_futures_tx_account_report_plan_path"]
    tx_report_sha = trading["tw_futures_tx_account_report_plan_sha256"]
    if (tx_report_path is not None or tx_report_sha is not None) and (
            account_calendar != "dated_futures_account_calendar_v1"
            or not isinstance(tx_report_path, str) or not tx_report_path.strip()
            or not isinstance(tx_report_sha, str) or re.fullmatch(r"[0-9a-f]{64}", tx_report_sha) is None):
        raise ValueError("TX account report plan requires a dated account, a path and a SHA256 pin")
    holiday_dates_source = trading["tw_futures_holiday_account_dates_source"]
    if holiday_dates_source is not None and (
            not isinstance(holiday_dates_source, str) or not holiday_dates_source.strip()
            or account_calendar != "dated_futures_account_calendar_v1"):
        raise ValueError("holiday account date evidence requires a path and the dated futures account calendar")
    holiday_valuation_source = trading["tw_futures_holiday_valuation_source"]
    if holiday_valuation_source is not None and (
            not isinstance(holiday_valuation_source, str) or not holiday_valuation_source.strip()
            or account_calendar != "dated_futures_account_calendar_v1"):
        raise ValueError("holiday valuation evidence requires a path and the dated futures account calendar")
    flat_holiday_scope = trading["tw_futures_flat_holiday_scope_path"]
    flat_holiday_sha = trading["tw_futures_flat_holiday_scope_sha256"]
    if (flat_holiday_scope is not None or flat_holiday_sha is not None) and (
            account_calendar != "dated_futures_account_calendar_v1"
            or source_clock_sha is None
            or not isinstance(flat_holiday_scope, str) or not flat_holiday_scope.strip()
            or not isinstance(flat_holiday_sha, str) or re.fullmatch(r"[0-9a-f]{64}", flat_holiday_sha) is None
            or holiday_dates_source is not None or holiday_valuation_source is not None):
        raise ValueError("flat holiday research requires pinned clock and scope, without an original holiday supplement")
    if account_calendar is not None and (
            trading["execution_mode"] != "tw_stock_context_futures_portfolio"
            or holding_policy != "carry"
            or trading["tw_futures_portfolio_capital_basis"] != "initial_margin"
            or not trading["tw_futures_portfolio_integer_contracts"]
            or decision_time not in {"08:45", "09:00"}
            or not entry_clock_path
            or training["loss_type"] not in {"log_utility", *_FUTURES_DATED_ADJOINTS}):
        raise ValueError("dated futures calendar requires receipt-bound chronological whole-contract margin training")
    feature_history = trading["tw_futures_feature_history_contract"]
    if feature_history not in (None, "futures_feature_only_history_v2"):
        raise ValueError("unsupported futures feature history contract")
    if feature_history is not None and (
            account_calendar != "dated_futures_account_calendar_v1"
            or walk_forward["lookback_context"] != "panel_history"
            or walk_forward.get("split_start_year") is None
            or not data["factorized_feature_manifest"]
            or data["panel_start_date"] is None):
        raise ValueError("futures feature history requires dated account, factorized features, an explicit source start and panel-history split")
    entry_capacity_policy = trading["tw_futures_portfolio_entry_capacity_policy"]
    if entry_capacity_policy not in {"previous_session", "single_contract_probe"}:
        raise ValueError("unsupported futures entry capacity policy")
    if entry_capacity_policy == "single_contract_probe" and (
            decision_time is None or data["tw_futures_require_prior_capacity"]):
        raise ValueError("probe orders require a receipt-bound decision clock and prior-capacity candidates disabled")
    opening_reference_path = trading["tw_futures_portfolio_opening_reference_path"]
    if opening_reference_path is not None and (
            not isinstance(opening_reference_path, str) or not opening_reference_path.strip()
            or decision_time not in {"08:45", "09:00"}
            or not phase_model_config["futures_causal_account_policy"]
            or training["model_name"] not in {"financial_transformer", "financial_transformer_model",
                                               "financial_token_transformer", "financial_tokenized_transformer"}):
        raise ValueError("opening reference requires a pinned source and a causal margin account decision clock")
    if decision_time is not None or entry_clock_path is not None:
        if (decision_time not in {"08:45", "09:00"}
                or not isinstance(entry_clock_path, str) or not entry_clock_path.strip()
                or trading["execution_mode"] != "tw_stock_context_futures_portfolio"
                or holding_policy != "carry"
                or trading["tw_futures_portfolio_capital_basis"] != "initial_margin"
                or not trading["tw_futures_portfolio_integer_contracts"]
                or data["tw_futures_current_open_feature"]
                or "next_session_open_gap_logret" not in data["feature_zero_fill"]):
            raise ValueError("futures decision clock requires 08:45/09:00, a receipt-bound entry path, "
                             "whole-contract margin carry and prior-only zero-gap stock features")
    if training["futures_funding_compile"] and (
        not training["futures_cuda_graph"] or training["backtest_compile"]
    ):
        raise ValueError("futures funding fusion requires futures_cuda_graph and an eager outer ledger")
    if training["futures_recurrent_fusion"] and not training["futures_funding_compile"]:
        raise ValueError("futures recurrent fusion requires the CUDA graph funding runtime")
    if training["futures_policy_implicit_entmax_backward"] and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or not phase_model_config["futures_causal_account_policy"]
        or phase_model_config["portfolio_output_mode"] != "score_entmax_log_cash"
    ):
        raise ValueError("implicit Entmax backward requires the causal exact futures account policy")
    capital_basis = trading["tw_futures_portfolio_capital_basis"]
    valuation_research = trading["tw_futures_portfolio_valuation_research_contract"]
    if valuation_research not in (None, "frozen_contract_value_research_v1"):
        raise ValueError("unsupported futures research valuation contract")
    if valuation_research is not None and capital_basis != 'initial_margin':
        raise ValueError("frozen valuation research currently requires the exact futures margin account")
    if capital_basis not in {"notional", "initial_margin"}:
        raise ValueError("futures capital basis must be notional or initial_margin")
    benchmark_mode = trading["tw_futures_portfolio_benchmark_mode"]
    if benchmark_mode not in {"legacy_front_holding_return", "tx_front_rolling_1x_gross"}:
        raise ValueError("unsupported futures portfolio benchmark mode")
    if benchmark_mode == "tx_front_rolling_1x_gross" and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or holding_policy != "carry"
    ):
        raise ValueError("TX rolling benchmark requires stock-context futures carry")
    benchmark_path = trading["tw_futures_portfolio_benchmark_data_path"]
    benchmark_sha = trading["tw_futures_portfolio_benchmark_sha256"]
    if benchmark_path is not None and (not str(benchmark_path).strip()
            or benchmark_mode != "tx_front_rolling_1x_gross" or benchmark_sha is None):
        raise ValueError("external TX benchmark requires rolling mode and a SHA-256 pin")
    if benchmark_sha is not None and (not isinstance(benchmark_sha, str) or len(benchmark_sha) != 64
            or any(c not in "0123456789abcdef" for c in benchmark_sha)):
        raise ValueError("invalid TX benchmark SHA-256 pin")
    prior_denomination = data["tw_futures_denomination_context_basis"] == "prior_settlement"
    prior_capacity = data["tw_futures_require_prior_capacity"]
    dated_margin_capacity = (
        prior_capacity and not prior_denomination
        and capital_basis == "initial_margin"
        and account_calendar == "dated_futures_account_calendar_v1"
        and entry_capacity_policy == "previous_session"
    )
    if (prior_denomination or prior_capacity) and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or not trading["tw_futures_portfolio_integer_contracts"]
        or holding_policy != "carry"
        or (capital_basis != "notional" and not dated_margin_capacity)
    ):
        raise ValueError("prior capacity requires integer notional or receipt-bound dated margin carry")
    if phase_model_config["futures_feature_rms_normalization"] and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
    ):
        raise ValueError("futures feature RMS requires the all-futures candidate sidecar")
    if phase_model_config["futures_flat_action_initialization"] and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or capital_basis != "initial_margin"
        or training["model_name"] != "financial_transformer"
        or phase_model_config["portfolio_output_mode"] != "score_entmax_log_cash"
    ):
        raise ValueError("flat futures initialization requires the margin score_entmax_log_cash policy")
    if phase_model_config["futures_notional_score_coordinates"] and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or capital_basis != "initial_margin"
        or training["model_name"] != "financial_transformer"
        or phase_model_config["portfolio_output_mode"] not in {"score_entmax_log_cash", "projection_l1"}
        or phase_model_config["center_long_short_logits"]
    ):
        raise ValueError("notional score coordinates require an uncentered margin allocation")
    if phase_model_config["futures_margin_amount_context"] and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or capital_basis != "initial_margin"
        or training["model_name"] != "financial_transformer"
    ):
        raise ValueError("margin amount context requires the financial-transformer dated-margin policy")
    if phase_model_config["futures_causal_account_policy"] and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or capital_basis != "initial_margin" or holding_policy != "carry"
        or not trading["tw_futures_portfolio_integer_contracts"]
        or training["model_name"] != "financial_transformer"
        or phase_model_config["portfolio_output_mode"] not in {"score_entmax_log_cash", "projection_l1"}
        or not phase_model_config["futures_margin_amount_context"]
        or phase_model_config["center_long_short_logits"]
        or phase_model_config["futures_current_open_feature"]
        or phase_model_config["futures_flat_action_initialization"]
        or phase_model_config["futures_denomination_hard_projection"]
        or training["futures_portfolio_training_surrogate_only"]
        or trading["portfolio_activation"] != "pre_normalized"
        or trading["long_only"] or trading["min_trade_weight"] != 0
    ):
        raise ValueError("causal account policy requires ordinary, prior-only, uncentered exact margin allocation")
    if not phase_model_config["futures_account_state_feedback"] and not phase_model_config["futures_causal_account_policy"]:
        raise ValueError("account-state feedback ablation requires the causal margin account policy")
    net_cap = phase_model_config["futures_net_notional_cap"]
    score_mode = phase_model_config["futures_market_only_score_mode"]
    budget_mode = phase_model_config["futures_market_gross_budget"]
    underlying_score = phase_model_config["futures_underlying_score"]
    reference_basis = phase_model_config["futures_reference_return_basis"]
    hierarchy=phase_model_config["futures_hierarchy_mode"]
    initial_gain = phase_model_config["futures_hierarchy_initial_gain"]
    if (isinstance(initial_gain, bool) or not isinstance(initial_gain, (int, float))
            or not 0.0 <= initial_gain <= 1.0 or (initial_gain and hierarchy == "off")):
        raise ValueError("hierarchy initial gain must be in [0, 1] and requires an active hierarchy")
    hpath=phase_model_config["futures_hierarchy_manifest_path"]
    hdigest=phase_model_config["futures_hierarchy_manifest_sha256"]
    if hierarchy!="off":
        from stockagent.data.futures_feature_hierarchy import MODES
        if (hierarchy not in MODES or trading["execution_mode"]!="tw_stock_context_futures_portfolio"
                or training["model_name"]!="financial_transformer" or not isinstance(hpath,str) or not hpath.strip()
                or not isinstance(hdigest,str) or len(hdigest)!=64 or any(c not in "0123456789abcdef" for c in hdigest)):
            raise ValueError("futures feature hierarchy requires a pinned dated panel and financial transformer")
    elif hpath is not None or hdigest is not None:
        raise ValueError("disabled feature hierarchy has an unused source")
    if reference_basis not in {"prior_trade", "previous_session_close", "previous_session_close_presence"} or (
        reference_basis != "prior_trade" and (
            trading["execution_mode"] != "tw_stock_context_futures_portfolio"
            or trading["tw_futures_portfolio_opening_reference_path"] is None
            or not phase_model_config["futures_causal_account_policy"]
        )
    ):
        raise ValueError("a previous session close feature requires the dated futures opening reference")
    from stockagent.data.tw_futures_issuer_route import ROUTED_SCORE_MODES
    if underlying_score not in ({"off", "own", "rotated"} | ROUTED_SCORE_MODES) or (underlying_score != "off" and score_mode == "off"):
        raise ValueError("an underlying score requires the market-only futures policy")
    route_path = phase_model_config["futures_issuer_route_path"]
    route_digest = phase_model_config["futures_issuer_route_sha256"]
    if underlying_score in ROUTED_SCORE_MODES:
        if (not isinstance(route_path, str) or not route_path.strip() or not isinstance(route_digest, str)
                or len(route_digest) != 64 or any(c not in "0123456789abcdef" for c in route_digest)):
            raise ValueError("preferred issuer score requires a source-pinned decision route")
    elif route_path is not None or route_digest is not None:
        raise ValueError("unused issuer route for the selected score")
    horizon_path = phase_model_config["futures_horizon_manifest_path"]
    horizon_digest = phase_model_config["futures_horizon_manifest_sha256"]
    value_path=phase_model_config["futures_one_lot_manifest_path"]
    value_digest=phase_model_config["futures_one_lot_manifest_sha256"]
    margin_path = phase_model_config["futures_margin_price_manifest_path"]
    margin_digest = phase_model_config["futures_margin_price_manifest_sha256"]
    adaptive = phase_model_config.get("adaptive_market_manifest_path")
    adaptive_digest = phase_model_config.get("adaptive_market_manifest_sha256")
    rate = phase_model_config.get("decision_rate_mode", "off")
    control = isinstance(rate, str) and rate.startswith("state_")
    if control and rate not in ("state_control", "state_compose") and trading["execution_mode"] != "tw_stock_context_futures_portfolio":
        raise ValueError("prior risk budgets require the physical futures calendar")
    if control and trading["execution_mode"] == "tw_stock_context_futures_portfolio" and (
            score_mode != "off" or budget_mode != "full" or underlying_score != "off"
            or not phase_model_config["futures_causal_account_policy"]
            or not phase_model_config["futures_account_state_feedback"]
            or phase_model_config["futures_residual_signal_context"]
            or phase_model_config["futures_feature_rms_normalization"]
            or phase_model_config["futures_beta_notional_cap"] is not None or net_cap is not None):
        raise ValueError("state control requires prior margin observations and physical account feedback")
    if isinstance(rate, str) and (rate.startswith("jepa_") or control) and (
            training["multi_gpu_strategy"] != "distributed_data_parallel"
            or training["ddp_trajectory_gradient_sync"] != "trajectory"
            or training["loss_type"] != "log_utility"
            or (trading["execution_mode"] == "tw_day_trade" and not (
                training["day_trade_training_annual_episodes"] and training["day_trade_annual_episode_sharding"]
                and training["day_trade_optimizer_step_per_trajectory"]))
            or (trading["execution_mode"] == "tw_stock_context_futures_portfolio"
                and not training["futures_portfolio_optimizer_step_per_trajectory"])):
        raise ValueError("market JEPA and state control require the owned DDP log-utility trajectory")
    if rate != "off":
        from stockagent.models.decision_rate import PROFILES, SPAN
        if isinstance(rate, str) and rate in SPAN and (
                phase_model_config["temporal_layers"] != 0
                or phase_model_config["use_time_pos"] or phase_model_config["use_symbol_pos"]
                or phase_model_config["d_model"] < 8 or phase_model_config["d_model"] % 8
                or training["lookback"] < 1 or phase_model_config["daily_context_layers"]):
            raise ValueError("causal envelope owns temporal aggregation and requires aligned widths")
        if (not isinstance(rate, str) or rate not in PROFILES
                or training["model_name"] != "financial_transformer"
                or trading["execution_mode"] not in {"tw_day_trade", "tw_stock_context_futures_portfolio"}
                or phase_model_config["portfolio_output_mode"] != "projection_l1"
                or not phase_model_config["factorized_sparse_projection"]
                or not phase_model_config["factorized_compact_projection"]
                or not phase_model_config["causal_feature_rms_normalization"]
                or phase_model_config["factorized_frozen_encoder_cache_bytes"]
                or (rate not in SPAN and training["lookback"] != 32) or hierarchy != "off"
                or training["train_symbol_compaction"] not in ("none", False)
                or trading["long_only"] or any((value_path, horizon_path, margin_path, adaptive))):
            raise ValueError("decision_rate_mode requires compatible full-axis causal sparse L1 inputs")
    if adaptive is not None or adaptive_digest is not None:
        native = trading["execution_mode"] == "tw_stock_context_futures_portfolio"
        if (not isinstance(adaptive, str) or not adaptive.strip()
                or not isinstance(adaptive_digest, str) or len(adaptive_digest) != 64
                or any(c not in "0123456789abcdef" for c in adaptive_digest)
                or training["model_name"] != "financial_transformer"
                or trading["execution_mode"] not in {"tw_day_trade", "tw_stock_context_futures_portfolio"}
                or phase_model_config["portfolio_output_mode"] != "projection_l1"
                or phase_model_config["causal_feature_rms_normalization"]
                or phase_model_config["futures_feature_rms_normalization"]
                or phase_model_config["factorized_sparse_projection"]
                or trading["long_only"] or hierarchy != "off"
                or any((value_path, horizon_path, margin_path))
                or (native and (score_mode != "absolute" or budget_mode != "fixed_quarter"
                                or not phase_model_config["futures_margin_amount_context"]
                                or underlying_score != "off"))):
            raise ValueError("adaptive market requires a pinned, unnormalized, full-axis L1 cash or dated futures policy")
    if margin_path is not None or margin_digest is not None:
        if (not isinstance(margin_path,str) or not margin_path.strip() or
                not isinstance(margin_digest,str) or len(margin_digest)!=64 or
                any(ch not in "0123456789abcdef" for ch in margin_digest) or
                trading["execution_mode"]!="tw_stock_context_futures_portfolio" or
                training["model_name"]!="financial_transformer" or budget_mode!="full" or
                score_mode!="absolute" or underlying_score!="off" or hierarchy!="off" or
                horizon_path is not None or value_path is not None or
                not phase_model_config["futures_margin_amount_context"] or
                phase_model_config["causal_feature_rms_normalization"] or phase_model_config["futures_feature_rms_normalization"]):
            raise ValueError("margin-price allocation requires its pinned native basis and full margin capacity")
    if value_path is not None or value_digest is not None:
        if (not isinstance(value_path,str) or not value_path.strip() or not isinstance(value_digest,str)
                or len(value_digest)!=64 or any(c not in "0123456789abcdef" for c in value_digest)
                or trading["execution_mode"]!="tw_stock_context_futures_portfolio" or training["model_name"]!="financial_transformer"
                or score_mode!="absolute" or budget_mode!="fixed_quarter" or underlying_score!="off" or horizon_path is not None
                or hierarchy!="off" or phase_model_config["futures_feature_rms_normalization"]
                or phase_model_config["causal_feature_rms_normalization"] or not phase_model_config["futures_margin_amount_context"]):
            raise ValueError("one-lot action values require a pinned native panel, causal integer account and absolute margin scores")
    if horizon_path is not None or horizon_digest is not None:
        if (not isinstance(horizon_path, str) or not horizon_path.strip()
                or not isinstance(horizon_digest, str) or len(horizon_digest) != 64
                or any(c not in "0123456789abcdef" for c in horizon_digest)
                or score_mode != "absolute" or budget_mode != "fixed_quarter"
                or underlying_score != "off" or not phase_model_config["futures_margin_amount_context"]
                or trading["tw_futures_portfolio_opening_reference_path"] is None):
            raise ValueError("session opportunity requires a pinned clock, absolute L1, and dated margin costs")
    if budget_mode not in {"full", "fixed_quarter", "learned_quarter"} or (
        budget_mode != "full" and score_mode == "off"
    ):
        raise ValueError("futures gross margin budgets require market-only L1 scores")
    if score_mode not in {"off", "absolute", "relative"}:
        raise ValueError("unknown futures market-only score mode")
    if score_mode != "off" and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or training["model_name"] != "financial_transformer"
        or not phase_model_config["futures_causal_account_policy"]
        or phase_model_config["futures_account_state_feedback"]
        or phase_model_config["portfolio_output_mode"] != "projection_l1"
    ):
        raise ValueError("market-only scores require a causal futures L1 model without state feedback")
    if net_cap is not None and (
        not isinstance(net_cap, (float, int)) or isinstance(net_cap, bool)
        or not math.isfinite(net_cap) or net_cap < 0
        or not phase_model_config["futures_causal_account_policy"]
    ):
        raise ValueError("prior net notional cap requires a causal account policy and a finite nonnegative cap")
    beta_cap = phase_model_config["futures_beta_notional_cap"]
    if (trading["execution_mode"] == "tw_stock_context_futures_portfolio"
            and training["model_name"] == "financial_transformer"
            and phase_model_config["portfolio_output_mode"] == "projection_l1"
            and (not phase_model_config["futures_causal_account_policy"]
                 or phase_model_config["projection_l1_scale_by_active_count"]
                 or net_cap is not None or beta_cap is not None)):
        raise ValueError("financial futures Projection L1 requires the unscaled causal margin allocator")
    if beta_cap is not None and (
        not isinstance(beta_cap, (float, int)) or isinstance(beta_cap, bool)
        or not math.isfinite(beta_cap) or beta_cap < 0
        or net_cap is not None or not phase_model_config["futures_causal_account_policy"]
        or trading["tw_futures_portfolio_benchmark_mode"] != "tx_front_rolling_1x_gross"
        or training["lookback"] < 2
    ):
        raise ValueError("prior beta notional cap requires causal TX observations, lookback >= 2 and no net cap")
    if phase_model_config["futures_residual_signal_context"] and (
        not phase_model_config["futures_causal_account_policy"]
        or trading["tw_futures_portfolio_benchmark_mode"] != "tx_front_rolling_1x_gross"
        or training["lookback"] < 2
    ):
        raise ValueError("residual signals require causal TX account observations and lookback >= 2")
    joint_tokens = phase_model_config["futures_joint_market_tokens"]
    if isinstance(joint_tokens, bool) or not isinstance(joint_tokens, int) or not 1 <= joint_tokens <= 64:
        raise ValueError("futures_joint_market_tokens must be an integer from 1 to 64")
    if joint_tokens != 4 and trading["execution_mode"] != "tw_stock_context_futures_portfolio":
        raise ValueError("joint futures market-token experiments require stock-context futures execution")
    step_drawdown = training["futures_training_max_drawdown"]
    if not isinstance(training["futures_training_stop_on_rejected_step"], bool):
        raise ValueError("futures_training_stop_on_rejected_step must be a boolean")
    if training["futures_training_risk_tangent"] and step_drawdown is None:
        raise ValueError("risk tangent requires futures_training_max_drawdown")
    if training["futures_training_risk_interior"] and not training["futures_training_risk_tangent"]:
        raise ValueError("risk interior requires the drawdown tangent")
    if step_drawdown is not None:
        if step_drawdown != "benchmark" and (
                not isinstance(step_drawdown, (float, int)) or isinstance(step_drawdown, bool)
                or not math.isfinite(step_drawdown) or not 0 < step_drawdown < 1):
            raise ValueError("futures_training_max_drawdown must be a fraction in (0,1) or benchmark")
        if (capital_basis != "initial_margin"
                or trading["execution_mode"] != "tw_stock_context_futures_portfolio"
                or not training["futures_portfolio_optimizer_step_per_trajectory"]
                or training["loss_type"] != "log_utility"
                or training["lr_scheduler"] != "warmup_cosine"
                or evaluation["gamma_turnover"] != 0
                or any(training["multitask_loss"][name] != 0 for name in
                       ("rank_ic_weight", "return_rank_ic_weight", "direction_weight", "volatility_regime_weight", "concentration_weight"))
                or any(phase_model_config[name] != 0 for name in ("dropout", "input_dropout", "candle_dropout"))):
            raise ValueError("exact policy step requires deterministic margin trajectory log_utility without auxiliary penalties and with a step scheduler")
    if capital_basis == "initial_margin":
        if (trading["execution_mode"] != "tw_stock_context_futures_portfolio"
                or holding_policy != "carry"
                or not trading["tw_futures_portfolio_integer_contracts"]
                or not trading["tw_futures_portfolio_margin_rules_path"]
                or training["model_name"] != "financial_transformer"
                or training["futures_portfolio_training_surrogate_only"]
                or training["backtest_compile"] or training["eval_backtest_compile"]
                or training["compile_loss"]
                or data["tw_futures_current_open_feature"]
                or training["financial_transformer"]["futures_denomination_aware_output"]
                or training["financial_transformer"]["portfolio_output_mode"] not in {
                    "learned_cash", "score_entmax_log_cash", "projection_l1"}
                or not data["tw_futures_expiry_settlement_valuation"]):
            raise ValueError("margin requires dated rules, FinancialTransformer, exact carry and eager ledger")
        multiplier = float(trading["tw_futures_portfolio_broker_margin_multiplier"])
        ratio = float(trading["tw_futures_portfolio_margin_liquidation_ratio"])
        if not math.isfinite(multiplier) or multiplier < 1:
            raise ValueError("broker margin multiplier must be finite and >= 1")
        if not math.isfinite(ratio) or not 0.25 <= ratio <= 1:
            raise ValueError("margin liquidation ratio must be in [0.25,1]")
    if holding_policy not in {"carry", "intraday"}:
        raise ValueError("tw_futures_portfolio_holding_policy must be carry or intraday")
    if holding_policy == "intraday" and (
        trading["execution_mode"] != "tw_stock_context_futures_portfolio"
        or not trading["tw_futures_portfolio_integer_contracts"]
        or not trading["tw_futures_portfolio_minute_data_path"]
        or data["tw_futures_expiry_settlement_valuation"]
    ):
        raise ValueError("intraday requires exact all-futures minute data and cannot use expiry valuation")
    _validate_tw_futures_portfolio_mode_contract(
        execution_mode=trading["execution_mode"],
        frequency=trading["frequency"],
        loss_type=training["loss_type"],
        max_volume_participation=trading["max_volume_participation"],
        buy_fee_rate=trading["buy_fee_rate"],
        sell_fee_rate=trading["sell_fee_rate"],
        lookback=training["lookback"],
        integer_contracts=trading[
            "tw_futures_portfolio_integer_contracts"
        ],
        integer_initial_capital=trading[
            "tw_futures_portfolio_integer_initial_capital"
        ],
        max_turnover_ratio=trading["max_turnover_ratio"],
    )
    _validate_tw_stock_context_futures_portfolio_mode_contract(
        execution_mode=trading["execution_mode"],
        model_name=training["model_name"],
        train_symbol_compaction=training["train_symbol_compaction"],
        model_portfolio_output_mode=phase_model_config["portfolio_output_mode"],
        futures_denomination_aware_output=phase_model_config[
            "futures_denomination_aware_output"
        ],
        futures_denomination_hard_projection=phase_model_config[
            "futures_denomination_hard_projection"
        ],
        futures_current_open_feature=phase_model_config[
            "futures_current_open_feature"
        ],
        data_futures_current_open_feature=data[
            "tw_futures_current_open_feature"
        ],
        denomination_context_basis=data["tw_futures_denomination_context_basis"],
        carry_valuation_max_abs_simple_return=data[
            "tw_futures_carry_valuation_max_abs_simple_return"
        ],
        expiry_settlement_valuation=data[
            "tw_futures_expiry_settlement_valuation"
        ],
        final_settlement_path=trading[
            "tw_futures_portfolio_final_settlement_path"
        ],
        day_trade_open_feature=data["day_trade_open_feature"],
        feature_shift_next_session=data["feature_shift_next_session"],
        feature_exclude=data["feature_exclude"],
        integer_contracts=trading[
            "tw_futures_portfolio_integer_contracts"
        ],
        futures_portfolio_training_surrogate_only=training[
            "futures_portfolio_training_surrogate_only"
        ],
        futures_portfolio_recoverable_backward=training[
            "futures_portfolio_recoverable_backward"
        ],
        futures_portfolio_optimizer_step_per_trajectory=training[
            "futures_portfolio_optimizer_step_per_trajectory"
        ],
        loss_type=training["loss_type"],
        trading_portfolio_activation=trading["portfolio_activation"],
        loss_portfolio_activation=training["loss_portfolio_activation"],
        return_rank_ic_weight=training["multitask_loss"]["return_rank_ic_weight"],
        direction_weight=training["multitask_loss"]["direction_weight"],
        volatility_regime_weight=training["multitask_loss"]["volatility_regime_weight"],
        concentration_weight=training["multitask_loss"]["concentration_weight"],
    )
    _validate_tw_stock_futures_day_trade_mode_contract(
        execution_mode=trading["execution_mode"],
        frequency=trading["frequency"],
        loss_type=training["loss_type"],
        max_turnover_ratio=trading["max_turnover_ratio"],
        max_volume_participation=trading["max_volume_participation"],
        volume_participation_equity=trading["volume_participation_equity"],
        buy_fee_rate=trading["buy_fee_rate"],
        sell_fee_rate=trading["sell_fee_rate"],
        fixed_fee_per_side_twd=trading[
            "tw_stock_futures_day_trade_fee_twd"
        ],
        initial_capital=trading[
            "tw_stock_futures_day_trade_initial_capital"
        ],
        entry_0900_source=trading[
            "tw_stock_futures_day_trade_0900_entry_source"
        ],
        entry_0900_data_path=trading[
            "tw_stock_futures_day_trade_0900_data_path"
        ],
        day_trade_open_feature=data["day_trade_open_feature"],
        long_only=trading["long_only"],
        model_portfolio_output_mode=phase_model_config["portfolio_output_mode"],
        center_long_short_logits=phase_model_config[
            "center_long_short_logits"
        ],
        projection_l1_scale_by_active_count=phase_model_config[
            "projection_l1_scale_by_active_count"
        ],
        trading_portfolio_activation=trading["portfolio_activation"],
        loss_portfolio_activation=training["loss_portfolio_activation"],
    )
    minute_rounding = trading["tw_stock_futures_day_trade_minute_capacity_rounding"]
    residual_policy = trading["tw_stock_futures_day_trade_residual_policy"]
    transition_path=trading['tw_stock_futures_day_trade_corporate_transition_path']
    if transition_path is not None and (not isinstance(transition_path,str) or not transition_path.strip() or residual_policy!='carry'):
        raise ValueError('corporate contract transitions require an explicit manifest path and residual carry')
    if residual_policy not in {"fail", "carry"}:
        raise ValueError("futures residual policy must be fail or carry")
    if residual_policy == "carry":
        if trading["execution_mode"] != "tw_stock_futures_day_trade_0845_minute":
            raise ValueError("residual carry requires physical minute execution")
        if not trading["tw_futures_portfolio_final_settlement_path"]:
            raise ValueError("residual carry requires official final settlement data")
        if training["futures_portfolio_recoverable_backward"]:
            raise ValueError("flat-failure recovery gradients cannot be used with residual carry")
        if not training["futures_portfolio_optimizer_step_per_trajectory"]:
            raise ValueError("residual carry requires full-trajectory optimizer cadence")
        if training["compile_loss"]:
            raise ValueError("residual carry requires compile_loss=false for the host data-validity gate; the daily ledger remains compiled")
        if not data["panel_start_date"] or str(data["panel_start_date"]) < "2020-03-23":
            raise ValueError("residual carry requires the verified minute horizon from 2020-03-23")
    recovery_objective = training["futures_minute_recovery_objective"]
    if recovery_objective not in {"residual_notional", "execution_utility"}:
        raise ValueError("futures minute recovery objective must be residual_notional or execution_utility")
    if recovery_objective != "residual_notional" and (
        (trading["execution_mode"] != "tw_stock_futures_day_trade_0845_minute"
         and not (trading["execution_mode"] == "tw_stock_context_futures_portfolio"
                  and holding_policy == "intraday"))
        or not training["futures_portfolio_recoverable_backward"]
    ):
        raise ValueError("execution utility recovery requires minute recoverable backward")
    if training["futures_minute_saturation_recovery"] and (
        trading["execution_mode"] != "tw_stock_futures_day_trade_0845_minute"
        or not training["futures_portfolio_recoverable_backward"]
    ):
        raise ValueError("futures minute saturation recovery requires minute recoverable backward")
    if minute_rounding not in {"floor", "ceil"}:
        raise ValueError("futures minute capacity rounding must be floor or ceil")
    if minute_rounding != "floor" and trading["execution_mode"] != "tw_stock_futures_day_trade_0845_minute":
        raise ValueError("futures minute capacity rounding requires minute execution")
    if trading["execution_mode"] == "tw_stock_futures_day_trade_0845_minute":
        if training["futures_portfolio_training_surrogate_only"]:
            raise ValueError("08:45 minute training requires the exact integer forward account")
        if (training["futures_portfolio_recoverable_backward"]
                and not training["futures_portfolio_optimizer_step_per_trajectory"]):
            raise ValueError("08:45 minute recoverable backward requires full-trajectory optimizer cadence")
    cutoff = trading["tw_stock_futures_day_trade_daily_proxy_before"]
    from stockagent.data.tw_stock_futures_quarantine import normalize_contract_days
    contract_days = normalize_contract_days(trading['tw_stock_futures_day_trade_quarantine_contract_days'])
    if contract_days and (trading['execution_mode'] != 'tw_stock_futures_day_trade_0845_minute' or cutoff is None):
        raise ValueError('contract-day quarantine requires receipt-backed historical minute execution')
    trading['tw_stock_futures_day_trade_quarantine_contract_days'] = contract_days
    quarantined_carry_policy = trading['tw_stock_futures_day_trade_quarantined_carry_policy']
    if quarantined_carry_policy not in ('reject', 'hold_official_settlement'):
        raise ValueError('quarantined carry policy must be reject or hold_official_settlement')
    if quarantined_carry_policy != 'reject' and (
        residual_policy != 'carry' or not contract_days
        or not trading['tw_stock_futures_day_trade_carry_evidence_path']
        or trading['tw_stock_futures_day_trade_quarantine_dates']
    ):
        raise ValueError('quarantined carry requires residual carry, explicit contract-days and official settlement evidence; whole-date quarantine is unsupported')
    quarantine = trading['tw_stock_futures_day_trade_quarantine_dates']
    if not isinstance(quarantine, list):
        raise ValueError('futures quarantine dates must be an explicit list')
    if quarantine:
        from datetime import date as _quarantine_date
        if trading['execution_mode'] != 'tw_stock_futures_day_trade_0845_minute':
            raise ValueError('futures quarantine dates require minute execution')
        trading['tw_stock_futures_day_trade_quarantine_dates'] = sorted({_quarantine_date.fromisoformat(str(d)).isoformat() for d in quarantine})
    if any(item['date'] in quarantine for item in contract_days):
        raise ValueError('contract-day quarantine must not overlap whole-date quarantine')
    if cutoff is not None:
        from datetime import date as _cutoff_date
        if trading["execution_mode"] != "tw_stock_futures_day_trade_0845_minute":
            raise ValueError("daily_proxy_before requires the stock futures minute execution mode")
        trading["tw_stock_futures_day_trade_daily_proxy_before"] = _cutoff_date.fromisoformat(str(cutoff)).isoformat()
    _validate_tw_index_derivatives_day_mode_contract(
        execution_mode=trading["execution_mode"],
        model_name=training["model_name"],
        loss_type=training["loss_type"],
        long_only=trading["long_only"],
        train_symbol_compaction=training["train_symbol_compaction"],
        return_rank_ic_weight=training["multitask_loss"]["return_rank_ic_weight"],
        direction_weight=training["multitask_loss"]["direction_weight"],
        volatility_regime_weight=training["multitask_loss"]["volatility_regime_weight"],
        concentration_weight=training["multitask_loss"]["concentration_weight"],
        explain_after_each_fold=training["explain_after_each_fold"],
    )
    _validate_tw_index_derivatives_tick_mode_contract(
        execution_mode=trading["execution_mode"],
        frequency=trading["frequency"],
        model_name=training["model_name"],
        loss_type=training["loss_type"],
        long_only=trading["long_only"],
        session=data["index_derivatives_tick_session"],
        execution_price_source=data["index_derivatives_tick_execution_price_source"],
        return_rank_ic_weight=training["multitask_loss"]["return_rank_ic_weight"],
        direction_weight=training["multitask_loss"]["direction_weight"],
        volatility_regime_weight=training["multitask_loss"]["volatility_regime_weight"],
        concentration_weight=training["multitask_loss"]["concentration_weight"],
    )
    open_gap_selected = (
        DAY_TRADE_OPEN_GAP_FEATURE in data["feature_include"]
        and not any(
            fnmatch.fnmatchcase(DAY_TRADE_OPEN_GAP_FEATURE, pattern)
            for pattern in data["feature_exclude"]
        )
    )
    if (
        open_gap_selected
        and trading["execution_mode"] != "tw_day_trade"
        and trading["execution_mode"] != "tw_minute"
        and trading["execution_mode"] != "tw_stock_futures_day_trade_0900"
        and trading["execution_mode"] != "tw_stock_futures_day_trade_0900_integer"
        and not (
            trading["execution_mode"] == "tw_stock_context_futures_portfolio"
            and trading["tw_futures_portfolio_integer_contracts"]
        )
        and trading["execution_mode"] not in TW_CARRYING_EXECUTION_MODES
    ):
        raise ValueError(
            f"data.feature_include={DAY_TRADE_OPEN_GAP_FEATURE!r} is available "
            "only with a phase-aware Taiwan execution mode; its row t value "
            "contains the next session's opening quote"
        )
    raw_minute_context_meta = data.get("minute_daily_context_panel_meta")
    data["minute_daily_context_panel_meta"] = (
        None
        if raw_minute_context_meta is None or not str(raw_minute_context_meta).strip()
        else str(raw_minute_context_meta).strip()
    )
    raw_minute_guidance_path = data.get("minute_daily_guidance_path")
    data["minute_daily_guidance_path"] = (
        None
        if raw_minute_guidance_path is None or not str(raw_minute_guidance_path).strip()
        else str(raw_minute_guidance_path).strip()
    )
    raw_day_trade_execution_root = data.get("day_trade_minute_execution_root")
    data["day_trade_minute_execution_root"] = (
        None
        if raw_day_trade_execution_root is None
        or not str(raw_day_trade_execution_root).strip()
        else str(raw_day_trade_execution_root).strip()
    )
    data["day_trade_minute_execution_allow_daily_proxy"] = bool(
        data["day_trade_minute_execution_allow_daily_proxy"]
    )
    data["day_trade_minute_execution_daily_proxy_price_policy"] = (
        normalize_day_trade_daily_proxy_price_policy(
            data["day_trade_minute_execution_daily_proxy_price_policy"])
    )
    data["day_trade_minute_execution_policy"] = (
        normalize_day_trade_minute_execution_policy(
            data["day_trade_minute_execution_policy"]
        )
    )
    if data["day_trade_minute_execution_root"] is not None:
        if trading["execution_mode"] != "tw_day_trade":
            raise ValueError(
                "data.day_trade_minute_execution_root is valid only for "
                "trading.execution_mode='tw_day_trade'"
            )
        if _normalized_contract_name(trading["frequency"]) != "daily":
            raise ValueError(
                "daily-model minute execution requires trading.frequency='daily'"
            )
        minute_policy = data["day_trade_minute_execution_policy"]
        required_participation = (
            1.0
            if minute_policy == DAY_TRADE_MINUTE_EXECUTION_POLICY_FULL_VOLUME
            else 0.5
        )
        if abs(
            float(trading["max_volume_participation"])
            - required_participation
        ) > 1.0e-12:
            raise ValueError(
                f"daily-model minute execution policy {minute_policy!r} requires "
                "trading.max_volume_participation="
                f"{required_participation}"
            )
    elif (
        data["day_trade_minute_execution_policy"]
        != DAY_TRADE_MINUTE_EXECUTION_POLICY_SCHEDULED
    ):
        raise ValueError(
            "non-default data.day_trade_minute_execution_policy requires "
            "data.day_trade_minute_execution_root"
        )
    if (
        (data["day_trade_physical_public_feature_path"] is not None
         or data["day_trade_inference_public_feature_path"] is not None)
        and not (
            trading["execution_mode"] == "tw_day_trade"
            and trading["tw_day_trade_unlimited_margin_conversion"]
        )
    ):
        raise ValueError(
            "data.day_trade_physical_public_feature_path / "
            "data.day_trade_inference_public_feature_path requires "
            "physical-FIFO tw_day_trade"
        )
    if bool(trading["tw_day_trade_unlimited_margin_conversion"]):
        if trading["execution_mode"] != "tw_day_trade":
            raise ValueError(
                "tw_day_trade_unlimited_margin_conversion is valid only for "
                "trading.execution_mode='tw_day_trade'"
            )
        if data["day_trade_minute_execution_root"] is not None:
            if data["day_trade_minute_execution_policy"] != (
                DAY_TRADE_MINUTE_EXECUTION_POLICY_SCHEDULED
            ):
                raise ValueError(
                    "physical FIFO day trade requires scheduled_events_50pct"
                )
            if data["day_trade_minute_execution_daily_proxy_price_policy"] != (
                DAILY_PROXY_PRICE_OFFICIAL
            ):
                raise ValueError(
                    "physical FIFO daily proxy requires official OPEN/CLOSE "
                    "without an adverse tick"
                )
        if _normalized_contract_name(trading["frequency"]) != "daily":
            raise ValueError(
                "daily unlimited-margin conversion requires frequency='daily'"
            )
        if normalize_commission_rebate_timing(
            trading["tw_commission_rebate_timing"]
        ) != "daily_close":
            raise ValueError(
                "daily unlimited-margin conversion requires "
                "tw_commission_rebate_timing='daily_close' so no rebate state "
                "is carried across sessions"
            )
        for name in (
            "tw_day_trade_margin_financing_ratio",
            "tw_day_trade_margin_financing_annual_rate",
            "tw_day_trade_margin_short_handling_fee_rate",
            "tw_day_trade_margin_short_annual_borrow_rate",
        ):
            value = float(trading[name])
            if not math.isfinite(value) or value < 0.0:
                raise ValueError(f"{name} must be finite and non-negative")
            trading[name] = value
    subscription_policy = str(trading["tw_day_trade_subscription_right_policy"])
    if subscription_policy not in {"reference_value_cash", "reject_held"}:
        raise ValueError("unsupported tw_day_trade_subscription_right_policy")
    if subscription_policy == "reject_held" and (
        trading["execution_mode"] != "tw_day_trade"
        or not trading["tw_day_trade_unlimited_margin_conversion"]
        or data["day_trade_minute_execution_root"] is None
    ):
        raise ValueError("reject_held subscription policy requires physical FIFO day trade")
    remainder_policy = str(trading["tw_day_trade_entry_remainder_policy"])
    if remainder_policy not in {"first_minute_only", "frozen_target_until_1320"}:
        raise ValueError("unsupported tw_day_trade_entry_remainder_policy")
    if remainder_policy == "frozen_target_until_1320":
        if (trading["execution_mode"] != "tw_day_trade"
                or float(trading["max_volume_participation"]) != 0.5
                or not trading["tw_day_trade_unlimited_margin_conversion"]
                or data["day_trade_minute_execution_root"] is None
                or training["day_trade_sparse_events"]
                or training.get("day_trade_training_annual_episodes", False)):
            raise ValueError("frozen target entry sweep requires dense continuous physical "
                             "carry without annual account resets")
    short_limit_up_penalty = trading["tw_day_trade_short_limit_up_penalty_rate"]
    if (isinstance(short_limit_up_penalty, bool)
            or not isinstance(short_limit_up_penalty, (int, float))
            or not math.isfinite(short_limit_up_penalty)
            or not 0 <= short_limit_up_penalty <= 1):
        raise ValueError("tw_day_trade_short_limit_up_penalty_rate must be finite in [0, 1]")
    if short_limit_up_penalty and (
        trading["execution_mode"] != "tw_day_trade"
        or not trading["tw_day_trade_unlimited_margin_conversion"]
        or data["day_trade_minute_execution_root"] is None
    ):
        raise ValueError("short limit-up penalty requires the physical FIFO day-trade account")
    if bool(trading["tw_day_trade_terminal_liquidation_unlimited_capacity"]):
        if not bool(trading["tw_day_trade_unlimited_margin_conversion"]):
            raise ValueError(
                "unlimited terminal day-trade liquidation requires the exact "
                "physical FIFO minute account"
            )
        if data["day_trade_minute_execution_root"] is None:
            raise ValueError(
                "unlimited terminal day-trade liquidation requires explicit "
                "minute/daily-proxy physical sessions"
            )
        if data["day_trade_minute_execution_policy"] != (
            DAY_TRADE_MINUTE_EXECUTION_POLICY_SCHEDULED
        ):
            raise ValueError(
                "unlimited terminal day-trade liquidation requires the "
                "scheduled 50%-minute execution policy"
            )
    for name in ("log_utility_risk_aversion", "log_utility_downside_aversion",
                 "log_utility_benchmark_shortfall_aversion"):
        value = evaluation[name]
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise ValueError(f"evaluation.{name} must be nonnegative and finite")
        if value and (training["loss_type"] != "log_utility"
                      or trading["execution_mode"] != "tw_day_trade"
                      or evaluation["gamma_turnover"] != 0):
            raise ValueError("risk-sensitive log growth requires physical day-trade log_utility without extra turnover penalty")
    if not isinstance(training["day_trade_dense_allocation_backward"], bool):
        raise ValueError("day_trade_dense_allocation_backward must be boolean")
    if training["day_trade_dense_allocation_backward"] and (
            not training["day_trade_sub_lot_recovery"]
            or training["model_name"] != "financial_transformer"
            or phase_model_config["portfolio_output_mode"] != "score_entmax_scale_separated_cash"):
        raise ValueError("dense allocation backward requires physical sub-lot recovery and the financial-transformer scale-separated allocator")
    if bool(training["day_trade_sub_lot_recovery"]):
        if (trading["execution_mode"] != "tw_day_trade"
                or str(trading["tw_corporate_action_mode"]).lower() != "avoid"
                or not trading["tw_day_trade_terminal_liquidation_unlimited_capacity"]
                or not trading["tw_day_trade_unlimited_margin_conversion"]
                or not data["day_trade_minute_execution_root"]
                or training["compile_loss"] is not False
                or training["loss_type"] != "log_utility"
                or not training["day_trade_optimizer_step_per_trajectory"]
                or phase_model_config["portfolio_mode"] not in {"auto", "long_short"}):
            raise ValueError("day_trade_sub_lot_recovery requires an exact flat-terminal long_short physical log-utility trajectory with compile_loss=false")
    if bool(training["day_trade_training_annual_episodes"]):
        if (trading["execution_mode"] != "tw_day_trade"
                or str(trading["tw_corporate_action_mode"]).lower() != "avoid"
                or not trading["tw_day_trade_terminal_liquidation_unlimited_capacity"]
                or not trading["tw_day_trade_unlimited_margin_conversion"]
                or not data["day_trade_minute_execution_root"]
                or training["loss_type"] not in {"log_utility"} | _ANNUAL_TRAJECTORY_OBJECTIVES
                or not training["day_trade_optimizer_step_per_trajectory"]):
            raise ValueError("annual training episodes require a flat-terminal physical return trajectory")
    dated_return_adjoint = (
        trading["execution_mode"] == "tw_stock_context_futures_portfolio"
        and training["loss_type"] in _FUTURES_DATED_ADJOINTS
    )
    if training["loss_type"] in FUTURES_MARKET_GROWTH_OBJECTIVES and (
            not dated_return_adjoint or trading["tw_futures_portfolio_benchmark_mode"] != "tx_front_rolling_1x_gross"):
        raise ValueError("market-independent growth requires the dated futures account and the rolling TX market factor")
    if training["futures_mgda_record_log_gradient"] and not (
        dated_return_adjoint and training["loss_type"] == _FUTURES_PARAMETER_MGDA
    ):
        raise ValueError("recording the log task gradient requires dated futures parameter-space Unit MGDA")
    interval = training["futures_mgda_refresh_interval"]
    frozen_packet = training["futures_replay_recorded_market_packet"]
    if type(frozen_packet) is not bool or (frozen_packet and not (
            dated_return_adjoint and training["loss_type"] == _FUTURES_PARAMETER_MGDA
            and phase_model_config["futures_market_only_score_mode"] != "off")):
        raise ValueError("recorded market packet replay requires compact dated futures parameter MGDA")
    if type(interval) is not int or interval < 1 or (interval > 1 and not training["futures_mgda_record_log_gradient"]):
        raise ValueError("MGDA refresh interval must be a positive integer; periodic solves require joint log recording")
    if dated_return_adjoint:
        if (account_calendar is None or not training["futures_portfolio_optimizer_step_per_trajectory"]
                or training["multi_gpu_strategy"] != "distributed_data_parallel"
                or training["ddp_trajectory_gradient_sync"] != "trajectory"
                or training["distributed_symbol_sharded_ledger"]
                or training["futures_training_max_drawdown"] is not None
                or any(phase_model_config[name] != 0 for name in ("dropout", "input_dropout", "candle_dropout"))
                or str(environment["amp_dtype"]).lower() in {"fp16", "float16", "half"}
                or evaluation["eval_log_utility_periods_per_year"] != 252
                or evaluation["gamma_sharpe"] != 1 or evaluation["gamma_turnover"] != 0
                or any(evaluation[name] != 0 for name in (
                    "eval_log_utility_pre_log_power", "eval_log_utility_log_shift"))
                or any(training["multitask_loss"][name] != 0 for name in (
                    "rank_ic_weight", "return_rank_ic_weight", "direction_weight",
                    "volatility_regime_weight", "concentration_weight", "net_exposure_weight"))):
            raise ValueError("futures Unit MGDA requires one dated exact unscaled DDP trajectory and pure return objectives")
    elif training["loss_type"] in _ANNUAL_TRAJECTORY_OBJECTIVES:
        if (not training["day_trade_training_annual_episodes"]
                or not training["day_trade_annual_episode_sharding"]
                or training["multi_gpu_strategy"] != "distributed_data_parallel"
                or training["ddp_trajectory_gradient_sync"] != "trajectory"
                or training["day_trade_sub_lot_recovery"]
                or training["day_trade_dense_allocation_backward"]
                or any(phase_model_config[name] != 0.0 for name in (
                    "dropout", "input_dropout", "candle_dropout"))
                or evaluation["eval_log_utility_periods_per_year"] != 252.0
                or evaluation["gamma_sharpe"] != 1.0
                or evaluation["gamma_turnover"] != 0.0
                or any(evaluation[name] != 0.0 for name in (
                    "log_utility_risk_aversion", "log_utility_downside_aversion",
                    "log_utility_benchmark_shortfall_aversion"))
                or any(training["multitask_loss"][name] != 0.0 for name in (
                    "return_rank_ic_weight", "direction_weight", "volatility_regime_weight",
                    "concentration_weight", "net_exposure_weight"))):
            raise ValueError("whole-account return adjoints require annual physical trajectory DDP without auxiliary losses")
        if (training["loss_type"] in {"trajectory_pcgrad_return", "trajectory_mgda_return",
                                      "trajectory_pcgrad_parameter", "trajectory_mgda_parameter",
                                      "trajectory_mgda_l2_parameter", "trajectory_mgda_l2_return", "trajectory_config_l2_parameter",
                                      "trajectory_dibs_l2_1_parameter", "trajectory_dibs_l2_5_parameter",
                                      "trajectory_upgrad_log_l2_parameter"}
                and str(environment.get("amp_dtype", "bf16")).lower() in {"fp16", "float16", "half"}):
            raise ValueError("multiobjective gradient surgery requires unscaled BF16/FP32 gradients")
    if training["sharpness_mode"] != "none":
        if (not training["day_trade_training_annual_episodes"]
                or not training["day_trade_optimizer_step_per_trajectory"]
                or not training["day_trade_annual_episode_sharding"]
                or training["multi_gpu_strategy"] != "distributed_data_parallel"
                or training["ddp_trajectory_gradient_sync"] != "trajectory"
                or training["loss_type"] not in {"log_utility", "trajectory_mgda_l2_parameter"}
                or training["futures_training_max_drawdown"] is not None
                or str(environment.get("amp_dtype", "bf16")).lower() in {"fp16", "float16", "half"}
                or evaluation["gamma_turnover"] != 0.0
                or any(evaluation[name] != 0.0 for name in (
                    "log_utility_risk_aversion", "log_utility_downside_aversion",
                    "log_utility_benchmark_shortfall_aversion"))
                or any(training["multitask_loss"][name] != 0.0 for name in (
                    "return_rank_ic_weight", "direction_weight", "volatility_regime_weight",
                    "concentration_weight", "net_exposure_weight"))):
            raise ValueError("sharpness requires unscaled complete annual log or unit-parameter-MGDA DDP without auxiliary losses or policy-step rollback")
    if bool(training["day_trade_optimizer_step_per_trajectory"]):
        if trading["execution_mode"] != "tw_day_trade":
            raise ValueError(
                "day_trade_optimizer_step_per_trajectory requires "
                "trading.execution_mode='tw_day_trade'"
            )
        if not bool(trading["tw_day_trade_unlimited_margin_conversion"]):
            raise ValueError(
                "day_trade_optimizer_step_per_trajectory requires the "
                "recurrent physical FIFO margin-carry account"
            )
        if data["day_trade_minute_execution_root"] is None:
            raise ValueError(
                "day_trade_optimizer_step_per_trajectory requires explicit "
                "minute/daily-proxy physical sessions"
            )
        if _normalized_contract_name(training["loss_type"]) not in (
            _TW_PHASE_RETURN_OBJECTIVES | _ANNUAL_TRAJECTORY_OBJECTIVES
        ):
            raise ValueError(
                "day_trade_optimizer_step_per_trajectory requires log utility "
                "or an explicitly supported complete-account return adjoint"
            )
        if bool(training["compile_loss"]):
            raise ValueError(
                "day_trade_optimizer_step_per_trajectory requires "
                "compile_loss=false; the physical session kernels remain compiled"
            )
    if (
        trading["execution_mode"] == "tw_minute"
        and data["minute_daily_context_panel_meta"] is not None
        and normalized_phase_model not in _TW_FINANCIAL_PHASE_HEAD_MODEL_NAMES
    ):
        raise ValueError(
            "tw_minute daily feature context currently requires "
            "training.model_name='financial_transformer' so minute and daily "
            "features can use separate encoders without repeating daily data"
        )
    taiwan_fee_schedule = TaiwanFeeSchedule(
        commission_rate=trading["tw_commission_rate"],
        commission_discount=trading["tw_commission_discount"],
        commission_rebate_timing=trading["tw_commission_rebate_timing"],
        stock_sell_tax=trading["tw_stock_sell_tax"],
        etf_sell_tax=trading["tw_etf_sell_tax"],
        day_trade_stock_sell_tax=trading["tw_day_trade_stock_sell_tax"],
        day_trade_etf_sell_tax=trading["tw_day_trade_etf_sell_tax"],
        minimum_commission=trading["tw_minimum_commission"],
        commission_rounding=trading["tw_commission_rounding"],
        tax_rounding=trading["tw_tax_rounding"],
        settlement_lag_sessions=trading["tw_settlement_lag_sessions"],
        cash_lot_size=trading["tw_cash_lot_size"],
        day_trade_default_lot_size=trading["tw_day_trade_lot_size"],
    )
    # Keep the normalized config payload canonical and typed exactly like the
    # validated execution schedule consumed by the backtest executor.
    trading["tw_commission_rate"] = taiwan_fee_schedule.commission_rate
    trading["tw_commission_discount"] = taiwan_fee_schedule.commission_discount
    trading["tw_commission_rebate_timing"] = (
        taiwan_fee_schedule.commission_rebate_timing
    )
    trading["tw_stock_sell_tax"] = taiwan_fee_schedule.stock_sell_tax
    trading["tw_etf_sell_tax"] = taiwan_fee_schedule.etf_sell_tax
    trading["tw_day_trade_stock_sell_tax"] = (
        taiwan_fee_schedule.day_trade_stock_sell_tax
    )
    trading["tw_day_trade_etf_sell_tax"] = taiwan_fee_schedule.day_trade_etf_sell_tax
    trading["tw_minimum_commission"] = taiwan_fee_schedule.minimum_commission
    trading["tw_commission_rounding"] = taiwan_fee_schedule.commission_rounding
    trading["tw_tax_rounding"] = taiwan_fee_schedule.tax_rounding
    trading["tw_settlement_lag_sessions"] = taiwan_fee_schedule.settlement_lag_sessions
    trading["tw_cash_lot_size"] = taiwan_fee_schedule.cash_lot_size
    trading["tw_day_trade_lot_size"] = taiwan_fee_schedule.day_trade_default_lot_size
    taiwan_short_schedule = TaiwanMarginShortSchedule(
        initial_margin_rate=trading["tw_short_initial_margin_rate"],
        maintenance_ratio=trading["tw_short_maintenance_ratio"],
        lot_size=trading["tw_short_lot_size"],
        handling_fee_rate=trading["tw_short_handling_fee_rate"],
    )
    trading["tw_short_initial_margin_rate"] = taiwan_short_schedule.initial_margin_rate
    trading["tw_short_maintenance_ratio"] = taiwan_short_schedule.maintenance_ratio
    trading["tw_short_lot_size"] = taiwan_short_schedule.lot_size
    trading["tw_short_handling_fee_rate"] = taiwan_short_schedule.handling_fee_rate
    if not isinstance(trading["tw_short_capacity_limit_enabled"], bool):
        raise ValueError("trading.tw_short_capacity_limit_enabled must be a boolean")
    corporate_action_mode = str(trading["tw_corporate_action_mode"]).strip().lower()
    if corporate_action_mode not in {"avoid", "exact"}:
        raise ValueError("trading.tw_corporate_action_mode must be 'avoid' or 'exact'")
    trading["tw_corporate_action_mode"] = corporate_action_mode
    claim_queue = trading["tw_corporate_action_claim_queue_sessions"]
    if isinstance(claim_queue, bool) or not isinstance(claim_queue, int):
        raise ValueError(
            "trading.tw_corporate_action_claim_queue_sessions must be an integer"
        )
    if claim_queue < trading["tw_settlement_lag_sessions"]:
        raise ValueError(
            "trading.tw_corporate_action_claim_queue_sessions must be at least "
            "tw_settlement_lag_sessions"
        )
    futures_data_path = str(trading["tw_index_futures_data_path"]).strip()
    if not futures_data_path:
        raise ValueError("trading.tw_index_futures_data_path must not be empty")
    trading["tw_index_futures_data_path"] = futures_data_path
    futures_portfolio_data_path = str(
        trading["tw_futures_portfolio_data_path"]
    ).strip()
    if not futures_portfolio_data_path:
        raise ValueError("trading.tw_futures_portfolio_data_path must not be empty")
    trading["tw_futures_portfolio_data_path"] = futures_portfolio_data_path
    raw_final_settlement_path = trading[
        "tw_futures_portfolio_final_settlement_path"
    ]
    trading["tw_futures_portfolio_final_settlement_path"] = (
        None
        if raw_final_settlement_path is None
        or not str(raw_final_settlement_path).strip()
        else str(raw_final_settlement_path).strip()
    )
    for fee_key in (
        "tw_futures_portfolio_fee_large_twd",
        "tw_futures_portfolio_fee_standard_twd",
        "tw_futures_portfolio_fee_stock_twd",
        "tw_futures_portfolio_fee_micro_twd",
    ):
        fee_value = float(trading[fee_key])
        if not math.isfinite(fee_value) or fee_value < 0.0:
            raise ValueError(f"trading.{fee_key} must be finite and non-negative")
        trading[fee_key] = fee_value
    integer_portfolio_fee = float(
        trading["tw_futures_portfolio_integer_fee_per_contract_per_side_twd"]
    )
    if not math.isfinite(integer_portfolio_fee) or integer_portfolio_fee < 0.0:
        raise ValueError(
            "trading.tw_futures_portfolio_integer_fee_per_contract_per_side_twd "
            "must be finite and non-negative"
        )
    trading[
        "tw_futures_portfolio_integer_fee_per_contract_per_side_twd"
    ] = integer_portfolio_fee
    commission_contract = trading["tw_futures_portfolio_integer_commission_contract"]
    if commission_contract is not None:
        from stockagent.data.tw_futures_portfolio_daily import SINOPAC_NETWORK_ORDER_COMMISSION_CONTRACT

        if (commission_contract != SINOPAC_NETWORK_ORDER_COMMISSION_CONTRACT
                or trading["execution_mode"] != "tw_stock_context_futures_portfolio"
                or not trading["tw_futures_portfolio_integer_contracts"]
                or trading["tw_futures_portfolio_capital_basis"] != "initial_margin"
                or trading["tw_futures_portfolio_holding_policy"] != "carry"):
            raise ValueError("network commissions require the dated carrying whole-contract margin account")
    integer_portfolio_capital = float(
        trading["tw_futures_portfolio_integer_initial_capital"]
    )
    if not math.isfinite(integer_portfolio_capital) or integer_portfolio_capital <= 0.0:
        raise ValueError(
            "trading.tw_futures_portfolio_integer_initial_capital must be finite "
            "and positive"
        )
    trading["tw_futures_portfolio_integer_initial_capital"] = integer_portfolio_capital
    all_futures_context_path = str(
        trading["tw_index_futures_all_products_context_path"]
    ).strip()
    if not all_futures_context_path:
        raise ValueError(
            "trading.tw_index_futures_all_products_context_path must not be empty"
        )
    trading["tw_index_futures_all_products_context_path"] = (
        all_futures_context_path
    )
    raw_afterhours_context_path = trading[
        "tw_index_futures_all_products_afterhours_context_path"
    ]
    if raw_afterhours_context_path is None:
        trading["tw_index_futures_all_products_afterhours_context_path"] = None
    else:
        afterhours_context_path = str(raw_afterhours_context_path).strip()
        trading["tw_index_futures_all_products_afterhours_context_path"] = (
            afterhours_context_path or None
        )
    trading["tw_index_futures_reference_product"] = (
        normalize_taifex_index_futures_product(
            trading["tw_index_futures_reference_product"]
        )
    )
    futures_initial_capital = float(trading["tw_index_futures_initial_capital"])
    futures_max_abs_exposure = float(trading["tw_index_futures_max_abs_exposure"])
    futures_basket_fee_penalty = float(trading["tw_index_futures_basket_fee_penalty"])
    if not math.isfinite(futures_initial_capital) or futures_initial_capital <= 0.0:
        raise ValueError("tw_index_futures_initial_capital must be positive and finite")
    if (
        not math.isfinite(futures_max_abs_exposure)
        or not 0.0 < futures_max_abs_exposure <= 1.0
    ):
        raise ValueError("tw_index_futures_max_abs_exposure must be in (0, 1]")
    if (
        not math.isfinite(futures_basket_fee_penalty)
        or futures_basket_fee_penalty < 0.0
    ):
        raise ValueError(
            "tw_index_futures_basket_fee_penalty must be finite and non-negative"
        )

    def futures_triple(name: str) -> tuple[float, float, float]:
        raw_values = trading[name]
        if isinstance(raw_values, (str, bytes)):
            raise ValueError(f"trading.{name} must contain TX, MTX, and TMF values")
        values = tuple(float(value) for value in raw_values)
        if len(values) != 3 or any(
            not math.isfinite(value) or value < 0.0 for value in values
        ):
            raise ValueError(
                f"trading.{name} must contain three finite non-negative values"
            )
        trading[name] = list(values)
        return values

    futures_exchange_fees = futures_triple(
        "tw_index_futures_exchange_and_clearing_fee_per_side_twd"
    )
    futures_total_fees = futures_triple("tw_index_futures_total_fee_per_side_twd")
    futures_slippage = futures_triple("tw_index_futures_slippage_points_per_side")
    futures_sell_tax_rate = float(trading["tw_index_futures_sell_transaction_tax_rate"])
    if not math.isfinite(futures_sell_tax_rate) or futures_sell_tax_rate < 0.0:
        raise ValueError(
            "tw_index_futures_sell_transaction_tax_rate must be finite and non-negative"
        )
    trading["tw_index_futures_sell_transaction_tax_rate"] = futures_sell_tax_rate
    if any(
        total + 1e-12 < exchange
        for total, exchange in zip(
            futures_total_fees, futures_exchange_fees, strict=True
        )
    ):
        raise ValueError(
            "tw_index_futures_total_fee_per_side_twd cannot be smaller than "
            "the exchange and clearing charge"
        )
    futures_broker_fees = tuple(
        total - exchange
        for total, exchange in zip(
            futures_total_fees, futures_exchange_fees, strict=True
        )
    )
    _ = FuturesCostSchedule(
        tax_rate=futures_sell_tax_rate,
        exchange_and_clearing_fee_per_side_twd=futures_exchange_fees,
        broker_fee_per_side_twd=futures_broker_fees,
        slippage_points_per_side=futures_slippage,
        basket_fee_penalty=futures_basket_fee_penalty,
    )
    trading["tw_index_futures_initial_capital"] = futures_initial_capital
    trading["tw_index_futures_max_abs_exposure"] = futures_max_abs_exposure
    trading["tw_index_futures_basket_fee_penalty"] = futures_basket_fee_penalty
    for key in (
        "tw_index_options_monthly_data_path",
        "tw_index_options_weekly_data_path",
    ):
        normalized = str(trading[key]).strip()
        if not normalized:
            raise ValueError(f"trading.{key} must not be empty")
        trading[key] = normalized
    derivatives_fraction = float(
        trading["tw_index_derivatives_day_maximum_capital_fraction"]
    )
    if not math.isfinite(derivatives_fraction) or not 0.0 < derivatives_fraction <= 1.0:
        raise ValueError(
            "tw_index_derivatives_day_maximum_capital_fraction must be in (0, 1]"
        )
    trading["tw_index_derivatives_day_maximum_capital_fraction"] = derivatives_fraction
    option_derivatives_fraction = float(
        trading["tw_index_derivatives_day_option_maximum_capital_fraction"]
    )
    if (
        not math.isfinite(option_derivatives_fraction)
        or not 0.0 <= option_derivatives_fraction <= derivatives_fraction
    ):
        raise ValueError(
            "tw_index_derivatives_day_option_maximum_capital_fraction must be "
            "in [0, tw_index_derivatives_day_maximum_capital_fraction]"
        )
    exposure_gate_init = float(
        trading["tw_index_derivatives_day_exposure_gate_init_logit"]
    )
    if not math.isfinite(exposure_gate_init):
        raise ValueError(
            "tw_index_derivatives_day_exposure_gate_init_logit must be finite"
        )
    trading["tw_index_derivatives_day_option_maximum_capital_fraction"] = (
        option_derivatives_fraction
    )
    trading["tw_index_derivatives_day_exposure_gate_init_logit"] = exposure_gate_init
    option_margin_a = float(
        trading["tw_index_derivatives_day_option_risk_margin_a_twd"]
    )
    option_margin_b = float(
        trading["tw_index_derivatives_day_option_risk_margin_b_twd"]
    )
    option_margin_c = float(
        trading["tw_index_derivatives_day_option_risk_margin_c_twd"]
    )
    if (
        not math.isfinite(option_margin_a)
        or not math.isfinite(option_margin_b)
        or not math.isfinite(option_margin_c)
        or option_margin_a <= 0.0
        or option_margin_b <= 0.0
        or option_margin_c < 0.0
        or option_margin_b > option_margin_a
    ):
        raise ValueError(
            "TXO margin snapshot must satisfy finite A >= B > 0 and C >= 0"
        )
    margin_as_of = str(
        trading["tw_index_derivatives_day_option_margin_schedule_as_of"]
    ).strip()
    if not margin_as_of:
        raise ValueError(
            "tw_index_derivatives_day_option_margin_schedule_as_of must not be empty"
        )
    margin_offsets = (
        str(trading["tw_index_derivatives_day_option_margin_offsets"]).strip().lower()
    )
    underlying_index_path = str(
        trading["tw_index_derivatives_day_underlying_index_path"]
    ).strip()
    if margin_offsets != "conservative_naked":
        raise ValueError(
            "tw_index_derivatives_day currently supports only conservative_naked "
            "short-option margin without unverified portfolio offsets"
        )
    if (
        bool(trading["tw_index_derivatives_day_allow_option_short"])
        and not underlying_index_path
    ):
        raise ValueError(
            "short TXO requires tw_index_derivatives_day_underlying_index_path"
        )
    trading["tw_index_derivatives_day_option_risk_margin_a_twd"] = option_margin_a
    trading["tw_index_derivatives_day_option_risk_margin_b_twd"] = option_margin_b
    trading["tw_index_derivatives_day_option_risk_margin_c_twd"] = option_margin_c
    trading["tw_index_derivatives_day_option_margin_schedule_as_of"] = margin_as_of
    trading["tw_index_derivatives_day_option_margin_offsets"] = margin_offsets
    trading["tw_index_derivatives_day_underlying_index_path"] = underlying_index_path
    _ = OptionDayCostSchedule(
        fixed_fee_per_contract_per_side_twd=trading[
            "tw_index_derivatives_day_option_fixed_fee_per_contract_per_side_twd"
        ],
        transaction_tax_rate=trading[
            "tw_index_derivatives_day_option_transaction_tax_rate"
        ],
        slippage_points_per_side=trading[
            "tw_index_derivatives_day_option_slippage_points_per_side"
        ],
    )
    for key in (
        "index_derivatives_tick_raw_root",
        "index_derivatives_tick_dataset_root",
        "index_derivatives_tick_bidask_capture_root",
    ):
        normalized_path = str(data[key]).strip()
        if not normalized_path:
            raise ValueError(f"data.{key} must not be empty")
        data[key] = normalized_path
    tick_session = _normalized_contract_name(data["index_derivatives_tick_session"])
    if tick_session != "day":
        raise ValueError(
            "data.index_derivatives_tick_session currently supports only 'day'"
        )
    data["index_derivatives_tick_session"] = tick_session
    tick_execution_source = _normalized_contract_name(
        data["index_derivatives_tick_execution_price_source"]
    )
    if tick_execution_source not in {
        "shioaji_bidask",
        "taifex_next_trade_proxy",
    }:
        raise ValueError(
            "data.index_derivatives_tick_execution_price_source is unsupported"
        )
    data["index_derivatives_tick_execution_price_source"] = tick_execution_source
    for key in (
        "index_derivatives_tick_execution_latency_ms",
        "index_derivatives_tick_execution_max_wait_ms",
        "index_derivatives_tick_max_transport_delay_ms",
    ):
        normalized_value = float(data[key])
        if not math.isfinite(normalized_value) or normalized_value < 0.0:
            raise ValueError(f"data.{key} must be finite and non-negative")
        if (
            key != "index_derivatives_tick_execution_latency_ms"
            and normalized_value <= 0.0
        ):
            raise ValueError(f"data.{key} must be positive")
        data[key] = normalized_value
    for key in (
        "index_derivatives_tick_decision_interval_seconds",
        "index_derivatives_tick_rolling_window_seconds",
        "index_derivatives_tick_warmup_seconds",
        "index_derivatives_tick_min_train_days",
        "index_derivatives_tick_val_days",
        "index_derivatives_tick_test_days",
    ):
        raw_value = data[key]
        if isinstance(raw_value, bool) or int(raw_value) != raw_value:
            raise ValueError(f"data.{key} must be an integer")
        normalized_value = int(raw_value)
        if normalized_value < 1:
            raise ValueError(f"data.{key} must be positive")
        data[key] = normalized_value
    if (
        data["index_derivatives_tick_warmup_seconds"]
        < data["index_derivatives_tick_rolling_window_seconds"]
    ):
        raise ValueError(
            "data.index_derivatives_tick_warmup_seconds must cover the rolling window"
        )
    tick_atm_fraction = float(data["index_derivatives_tick_atm_moneyness_fraction"])
    if not math.isfinite(tick_atm_fraction) or not 0.0 < tick_atm_fraction <= 0.25:
        raise ValueError(
            "data.index_derivatives_tick_atm_moneyness_fraction must be in (0, 0.25]"
        )
    data["index_derivatives_tick_atm_moneyness_fraction"] = tick_atm_fraction
    for key in (
        "tw_index_derivatives_tick_fee_rate_per_side",
        "tw_index_derivatives_tick_slippage_points_per_side",
        "tw_index_options_tick_fixed_fee_per_contract_per_side_twd",
        "tw_index_options_tick_transaction_tax_rate",
        "tw_index_options_tick_slippage_points_per_side",
    ):
        normalized_value = float(trading[key])
        if not math.isfinite(normalized_value) or normalized_value < 0.0:
            raise ValueError(f"trading.{key} must be finite and non-negative")
        trading[key] = normalized_value
    for key in (
        "tw_index_options_tick_initial_equity",
        "tw_index_options_tick_contract_multiplier",
        "tw_index_options_tick_risk_margin_a_twd",
        "tw_index_options_tick_risk_margin_b_twd",
        "tw_index_derivatives_tick_initial_equity",
        "tw_index_derivatives_tick_contract_multiplier",
    ):
        normalized_value = float(trading[key])
        if not math.isfinite(normalized_value) or normalized_value <= 0.0:
            raise ValueError(f"trading.{key} must be finite and positive")
        trading[key] = normalized_value
    option_capital_fraction = float(
        trading["tw_index_options_tick_maximum_capital_fraction"]
    )
    if (
        not math.isfinite(option_capital_fraction)
        or not 0.0 < option_capital_fraction <= 1.0
    ):
        raise ValueError(
            "trading.tw_index_options_tick_maximum_capital_fraction must be in (0,1]"
        )
    trading["tw_index_options_tick_maximum_capital_fraction"] = option_capital_fraction
    if (
        trading["tw_index_options_tick_risk_margin_b_twd"]
        > trading["tw_index_options_tick_risk_margin_a_twd"]
    ):
        raise ValueError("tw_index_options_tick_risk_margin_b_twd must not exceed A")
    # Report/post-processing leverage only. Canonical model/loss/backtest exposure stays unlevered.
    trading["max_turnover_ratio"] = max(0.0, float(trading["max_turnover_ratio"]))
    trading["max_volume_participation"] = max(
        0.0, float(trading["max_volume_participation"])
    )
    trading["volume_participation_equity"] = max(
        1e-12, float(trading["volume_participation_equity"])
    )
    trading["reporting_leverage"] = max(0.0, float(trading["reporting_leverage"]))
    trading["min_trade_weight"] = max(0.0, float(trading["min_trade_weight"]))
    trading["portfolio_activation"] = normalize_portfolio_activation(
        trading["portfolio_activation"]
    )
    evaluation = raw.setdefault("evaluation", {})
    loss_activation = (
        str(training["loss_portfolio_activation"]).strip().lower().replace("-", "_")
    )
    if loss_activation in {"", "auto", "trading", "same", "same_as_trading"}:
        training["loss_portfolio_activation"] = "auto"
    else:
        training["loss_portfolio_activation"] = normalize_portfolio_activation(
            loss_activation
        )
    loss_min_trade_weight = training["loss_min_trade_weight"]
    if loss_min_trade_weight is None or str(loss_min_trade_weight).strip().lower() in {
        "",
        "auto",
        "trading",
        "same",
        "same_as_trading",
    }:
        training["loss_min_trade_weight"] = None
    else:
        training["loss_min_trade_weight"] = max(0.0, float(loss_min_trade_weight))
    fee_per_side_raw = trading.get("fee_per_side", None)
    buy_fee_raw = trading.get("buy_fee_rate", None)
    sell_fee_raw = trading.get("sell_fee_rate", None)

    if buy_fee_raw is None and sell_fee_raw is None:
        fee = float(fee_per_side_raw or 0.0)
        trading["buy_fee_rate"] = fee
        trading["sell_fee_rate"] = fee
    else:
        trading["buy_fee_rate"] = float(
            buy_fee_raw if buy_fee_raw is not None else fee_per_side_raw or 0.0
        )
        trading["sell_fee_rate"] = float(
            sell_fee_raw if sell_fee_raw is not None else fee_per_side_raw or 0.0
        )

    trading["crypto_stateful_proximal_allocator"] = bool(
        trading["crypto_stateful_proximal_allocator"]
    )
    trading["crypto_proximal_cost_multiplier"] = float(
        trading["crypto_proximal_cost_multiplier"]
    )
    trading["crypto_execution_minute_utc"] = int(
        trading["crypto_execution_minute_utc"]
    )
    trading["crypto_announced_exit_unlimited_volume"] = bool(
        trading["crypto_announced_exit_unlimited_volume"]
    )
    if (
        not math.isfinite(trading["crypto_proximal_cost_multiplier"])
        or trading["crypto_proximal_cost_multiplier"] < 0.0
    ):
        raise ValueError(
            "trading.crypto_proximal_cost_multiplier must be finite and nonnegative"
        )

    # Legacy key is accepted as input but removed from the normalized config payload.
    trading.pop("fee_per_side", None)
    _validate_crypto_perpetual_mode_contract(
        execution_mode=trading["execution_mode"],
        frequency=trading["frequency"],
        loss_type=training["loss_type"],
        buy_fee_rate=trading["buy_fee_rate"],
        sell_fee_rate=trading["sell_fee_rate"],
        use_tw_public_rules=data["use_tw_public_rules"],
        portfolio_output_mode=phase_model_config["portfolio_output_mode"],
        stateful_proximal_allocator=trading[
            "crypto_stateful_proximal_allocator"
        ],
        proximal_cost_multiplier=trading[
            "crypto_proximal_cost_multiplier"
        ],
        execution_minute_utc=trading["crypto_execution_minute_utc"],
        announced_exit_unlimited_volume=trading["crypto_announced_exit_unlimited_volume"],
        optimizer_step_per_trajectory=training[
            "crypto_optimizer_step_per_trajectory"
        ],
    )
    return raw


_CONFIG_SNAPSHOT_CACHE: OrderedDict[
    tuple[bool, str], tuple[dict[Path, tuple[int, ...]], ExperimentConfig]
] = OrderedDict()
_CONFIG_SNAPSHOT_LOCK = RLock()
_CONFIG_SNAPSHOT_MAX_ENTRIES = 64


def clear_config_snapshot_cache() -> None:
    """Release parsed CPU-only configuration snapshots, never runtime state."""
    with _CONFIG_SNAPSHOT_LOCK:
        _CONFIG_SNAPSHOT_CACHE.clear()


def _config_sources_unchanged(sources: dict[Path, tuple[int, ...]]) -> bool:
    try:
        return bool(sources) and all(
            _config_source_identity(path) == identity for path, identity in sources.items()
        )
    except OSError:
        return False


def load_config_cached(path: str | Path) -> ExperimentConfig:
    """Reuse validated setup only while every inherited source is unchanged.

    No TTL, source-data cache or mutable configuration is shared with callers.
    Check both sides of the copy so a concurrent edit cannot admit an old
    snapshot. A miss still uses the canonical complete loader and validation.
    Keep the requested lexical path: resolving a symlink once would miss its
    later retargeting. Failed/partial loads are never cached.
    """
    original = Path(path).expanduser()
    requested = original.absolute()
    key = (original.is_absolute(), str(requested))
    with _CONFIG_SNAPSHOT_LOCK:
        cached = _CONFIG_SNAPSHOT_CACHE.get(key)
        if cached is not None:
            _CONFIG_SNAPSHOT_CACHE.move_to_end(key)
    if cached is not None and _config_sources_unchanged(cached[0]):
        result = deepcopy(cached[1])
        if _config_sources_unchanged(cached[0]):
            return result
        with _CONFIG_SNAPSHOT_LOCK:
            if _CONFIG_SNAPSHOT_CACHE.get(key) is cached:
                del _CONFIG_SNAPSHOT_CACHE[key]
        raise ValueError(f"Config source changed during cached load: {requested}")
    with _CONFIG_SNAPSHOT_LOCK:
        if _CONFIG_SNAPSHOT_CACHE.get(key) is cached:
            _CONFIG_SNAPSHOT_CACHE.pop(key, None)
    sources: dict[Path, tuple[int, ...]] = {}
    requested_identity = _config_source_identity(requested)
    # The canonical loader resolves relative paths before following inheritance,
    # but retains absolute paths. Preserve that behavior for symlinked configs.
    config = load_config(original, source_signatures=sources)
    if _config_source_identity(requested) != requested_identity:
        raise ValueError(f"Config source changed during load: {requested}")
    sources[requested] = requested_identity
    if not _config_sources_unchanged(sources):
        raise ValueError(f"Config source changed during load: {requested}")
    result = deepcopy(config)
    if not _config_sources_unchanged(sources):
        raise ValueError(f"Config source changed during config copy: {requested}")
    with _CONFIG_SNAPSHOT_LOCK:
        _CONFIG_SNAPSHOT_CACHE[key] = (sources, config)
        _CONFIG_SNAPSHOT_CACHE.move_to_end(key)
        while len(_CONFIG_SNAPSHOT_CACHE) > _CONFIG_SNAPSHOT_MAX_ENTRIES:
            _CONFIG_SNAPSHOT_CACHE.popitem(last=False)
    return result


def load_config(
    path: str | Path, *, source_signatures: dict[Path, tuple[int, ...]] | None = None,
) -> ExperimentConfig:
    raw = (_load_raw_config(path) if source_signatures is None
           else _load_raw_config(path, source_signatures=source_signatures))
    _validate_raw_config_bool_types(raw)
    raw = _merge_defaults(raw)
    training_raw = raw["training"]
    _validate_config_keys(raw, ExperimentConfig, section="")
    _validate_config_keys(raw["runner"], RunnerConfig, section="runner")
    _validate_config_keys(raw["environment"], EnvironmentConfig, section="environment")
    _validate_config_keys(raw["data"], DataConfig, section="data")
    _validate_config_keys(
        raw["walk_forward"], WalkForwardConfig, section="walk_forward"
    )
    _validate_config_keys(raw["trading"], TradingConfig, section="trading")
    _validate_config_keys(training_raw, TrainingConfig, section="training")
    _validate_config_keys(raw["evaluation"], EvaluationConfig, section="evaluation")
    nested_training_schemas = _nested_training_schemas()
    for section_name, schema in nested_training_schemas.items():
        _validate_config_keys(
            training_raw[section_name],
            schema,
            section=f"training.{section_name}",
        )
    return ExperimentConfig(
        experiment_name=raw["experiment_name"],
        runner=RunnerConfig(**raw["runner"]),
        environment=EnvironmentConfig(**raw["environment"]),
        data=DataConfig(**raw["data"]),
        walk_forward=WalkForwardConfig(**raw["walk_forward"]),
        trading=TradingConfig(**raw["trading"]),
        training=TrainingConfig(
            non_blocking_transfer=training_raw["non_blocking_transfer"],
            model_name=training_raw["model_name"],
            seed=training_raw["seed"],
            multi_gpu_strategy=training_raw["multi_gpu_strategy"],
            ddp_bucket_cap_mb=training_raw["ddp_bucket_cap_mb"],
            ddp_broadcast_buffers=training_raw["ddp_broadcast_buffers"],
            ddp_trajectory_gradient_sync=training_raw["ddp_trajectory_gradient_sync"],
            day_trade_annual_episode_sharding=training_raw["day_trade_annual_episode_sharding"],
            day_trade_annual_episode_world_size=training_raw["day_trade_annual_episode_world_size"],
            distributed_symbol_sharded_ledger=training_raw[
                "distributed_symbol_sharded_ledger"
            ],
            distributed_replicated_ledger_local_metadata=training_raw[
                "distributed_replicated_ledger_local_metadata"
            ],
            distributed_symbol_sharded_pack_metadata=training_raw[
                "distributed_symbol_sharded_pack_metadata"
            ],
            distributed_symbol_sharded_pack_scalars=training_raw[
                "distributed_symbol_sharded_pack_scalars"
            ],
            distributed_symbol_sharded_skip_noop_collectives=training_raw[
                "distributed_symbol_sharded_skip_noop_collectives"
            ],
            enable_torch_compile=training_raw["enable_torch_compile"],
            factorized_encoder_checkpoint=training_raw["factorized_encoder_checkpoint"],
            auto_torch_compile_sharpe=training_raw["auto_torch_compile_sharpe"],
            torch_compile_mode=training_raw["torch_compile_mode"],
            torchinductor_cache_dir=training_raw["torchinductor_cache_dir"],
            triton_cache_dir=training_raw["triton_cache_dir"],
            cuda_cache_path=training_raw["cuda_cache_path"],
            compile_loss=training_raw["compile_loss"],
            futures_portfolio_training_surrogate_only=training_raw[
                "futures_portfolio_training_surrogate_only"
            ],
            futures_portfolio_recoverable_backward=training_raw[
                "futures_portfolio_recoverable_backward"
            ],
            futures_cuda_graph=training_raw["futures_cuda_graph"],
            futures_funding_compile=training_raw["futures_funding_compile"],
            futures_recurrent_fusion=training_raw["futures_recurrent_fusion"],
            futures_policy_implicit_entmax_backward=training_raw["futures_policy_implicit_entmax_backward"],
            futures_mgda_record_log_gradient=training_raw["futures_mgda_record_log_gradient"],
            futures_mgda_refresh_interval=training_raw["futures_mgda_refresh_interval"],
            futures_replay_recorded_market_packet=training_raw["futures_replay_recorded_market_packet"],
            futures_minute_saturation_recovery=training_raw["futures_minute_saturation_recovery"],
            futures_minute_recovery_objective=training_raw["futures_minute_recovery_objective"],
            futures_portfolio_optimizer_step_per_trajectory=training_raw[
                "futures_portfolio_optimizer_step_per_trajectory"
            ],
            futures_training_max_drawdown=training_raw["futures_training_max_drawdown"],
            futures_training_risk_tangent=training_raw["futures_training_risk_tangent"],
            futures_training_risk_interior=training_raw["futures_training_risk_interior"],
            futures_training_stop_on_rejected_step=training_raw[
                "futures_training_stop_on_rejected_step"
            ],
            day_trade_optimizer_step_per_trajectory=training_raw[
                "day_trade_optimizer_step_per_trajectory"
            ],
            day_trade_sub_lot_recovery=training_raw["day_trade_sub_lot_recovery"],
            day_trade_dense_allocation_backward=training_raw["day_trade_dense_allocation_backward"],
            day_trade_training_annual_episodes=training_raw["day_trade_training_annual_episodes"],
            crypto_optimizer_step_per_trajectory=training_raw[
                "crypto_optimizer_step_per_trajectory"
            ],
            compile_model_dynamic_symbols=training_raw["compile_model_dynamic_symbols"],
            compile_loss_dynamic_symbols=training_raw["compile_loss_dynamic_symbols"],
            compile_eval_model=training_raw["compile_eval_model"],
            loss_portfolio_activation=training_raw["loss_portfolio_activation"],
            loss_min_trade_weight=training_raw["loss_min_trade_weight"],
            warm_start_from_previous_fold=training_raw["warm_start_from_previous_fold"],
            pretrained_initialization_root=training_raw.get(
                "pretrained_initialization_root"
            ),
            pretrained_initialization_fold_policy=str(
                training_raw.get(
                    "pretrained_initialization_fold_policy",
                    "matching_train_and_validation_years",
                )
            ),
            pretrained_initialization_feature_adapter=str(
                training_raw.get("pretrained_initialization_feature_adapter", "none")
            ),
            pretrained_initialization_symbol_adapter=str(
                training_raw.get("pretrained_initialization_symbol_adapter", "exact")
            ),
            pretrained_initialization_require_exact_backbone=bool(
                training_raw.get(
                    "pretrained_initialization_require_exact_backbone", True
                )
            ),
            pretrained_initialization_validation_guard=bool(
                training_raw.get(
                    "pretrained_initialization_validation_guard", False
                )
            ),
            pretrained_initialization_require_improvement_over_flat_cash=bool(
                training_raw.get(
                    "pretrained_initialization_require_improvement_over_flat_cash",
                    False,
                )
            ),
            pretrained_initialization_trainable_parameter_prefixes=[
                str(value)
                for value in training_raw.get(
                    "pretrained_initialization_trainable_parameter_prefixes", []
                )
            ],
            chunk_rows=training_raw["chunk_rows"],
            eval_model_chunk_rows=training_raw["eval_model_chunk_rows"],
            eval_backtest_chunk_rows=training_raw["eval_backtest_chunk_rows"],
            eval_backtest_chunk_rows_auto=training_raw["eval_backtest_chunk_rows_auto"],
            eval_backtest_compile=training_raw["eval_backtest_compile"],
            eval_auto_chunk_rows_cap=training_raw["eval_auto_chunk_rows_cap"],
            train_symbol_compaction=training_raw["train_symbol_compaction"],
            train_symbol_compaction_bucket_size=int(
                training_raw["train_symbol_compaction_bucket_size"]
            ),
            backtest_autotune=training_raw["backtest_autotune"],
            backtest_compile=training_raw["backtest_compile"],
            backtest_compile_stateful=training_raw["backtest_compile_stateful"],
            backtest_compile_dynamic=training_raw["backtest_compile_dynamic"],
            tw_dual_session_cuda_graph=training_raw[
                "tw_dual_session_cuda_graph"
            ],
            tw_continuous_compile_chunk_rows=training_raw[
                "tw_continuous_compile_chunk_rows"
            ],
            tw_continuous_gradient_horizon_rows=training_raw[
                "tw_continuous_gradient_horizon_rows"
            ],
            inference_backtest_autotune=training_raw["inference_backtest_autotune"],
            inference_backtest_compile=training_raw["inference_backtest_compile"],
            backtest_verbose=training_raw["backtest_verbose"],
            strict_no_fallback=training_raw["strict_no_fallback"],
            backtest_checkpoint_chunk_rows=training_raw[
                "backtest_checkpoint_chunk_rows"
            ],
            day_trade_event_compression=training_raw[
                "day_trade_event_compression"
            ],
            day_trade_sparse_events=training_raw["day_trade_sparse_events"],
            day_trade_sparse_event_slots=training_raw[
                "day_trade_sparse_event_slots"
            ],
            runtime_shape_check=training_raw["runtime_shape_check"],
            allow_dynamic_symbols=training_raw["allow_dynamic_symbols"],
            lookback=training_raw["lookback"],
            temporal_basis_covariance_lag_batch_size=training_raw["temporal_basis_covariance_lag_batch_size"],
            temporal_basis_covariance_cpu_threads=training_raw["temporal_basis_covariance_cpu_threads"],
            batch_size_train=training_raw["batch_size_train"],
            batch_size_eval=training_raw["batch_size_eval"],
            minute_decision_chunk_rows=training_raw["minute_decision_chunk_rows"],
            minute_eval_decision_chunk_rows=training_raw[
                "minute_eval_decision_chunk_rows"
            ],
            minute_full_day_credit_assignment=training_raw[
                "minute_full_day_credit_assignment"
            ],
            minute_full_day_activation_checkpoint=training_raw[
                "minute_full_day_activation_checkpoint"
            ],
            minute_stateful_proximal_allocator=training_raw[
                "minute_stateful_proximal_allocator"
            ],
            minute_proximal_cost_multiplier=training_raw[
                "minute_proximal_cost_multiplier"
            ],
            minute_cache_days_on_cpu=training_raw["minute_cache_days_on_cpu"],
            minute_cpu_cache_gb=training_raw["minute_cpu_cache_gb"],
            minute_data_workers=training_raw["minute_data_workers"],
            min_batch_size=training_raw["min_batch_size"],
            auto_batch_size=training_raw["auto_batch_size"],
            vram_budget_gb=training_raw["vram_budget_gb"],
            vram_safety_margin_gb=training_raw["vram_safety_margin_gb"],
            target_vram_fraction=training_raw["target_vram_fraction"],
            epochs=training_raw["epochs"],
            early_stopping_no_improve_ratio=training_raw[
                "early_stopping_no_improve_ratio"
            ],
            early_stopping_reference_epochs=training_raw["early_stopping_reference_epochs"],
            early_stopping_min_delta=training_raw["early_stopping_min_delta"],
            best_checkpoint_max_epoch=training_raw["best_checkpoint_max_epoch"],
            val_interval_epochs=training_raw["val_interval_epochs"],
            curve_test_interval=training_raw["curve_test_interval"],
            record_epoch_curve=training_raw["record_epoch_curve"],
            curve_plot_interval=training_raw["curve_plot_interval"],
            curve_plot_async=training_raw["curve_plot_async"],
            plot_backend=training_raw["plot_backend"],
            epoch_test_curve=training_raw["epoch_test_curve"],
            defer_epoch_curve_plot_until_end=training_raw[
                "defer_epoch_curve_plot_until_end"
            ],
            debug_timing_sync=training_raw["debug_timing_sync"],
            explain_after_each_fold=training_raw["explain_after_each_fold"],
            explain_top_k=training_raw["explain_top_k"],
            explain_max_rows=training_raw["explain_max_rows"],
            explain_ig_steps=training_raw["explain_ig_steps"],
            explain_ig_batch_size=training_raw["explain_ig_batch_size"],
            explain_sample_method=training_raw["explain_sample_method"],
            explain_perturb=training_raw["explain_perturb"],
            explain_perturb_batch_size=training_raw["explain_perturb_batch_size"],
            explain_perturb_max_auto_batch_size=training_raw[
                "explain_perturb_max_auto_batch_size"
            ],
            explain_perturb_max_input_elements=training_raw[
                "explain_perturb_max_input_elements"
            ],
            explain_counterfactual_compile=training_raw[
                "explain_counterfactual_compile"
            ],
            explain_write_plots=training_raw["explain_write_plots"],
            explain_report_style=training_raw["explain_report_style"],
            explain_plot_theme=training_raw["explain_plot_theme"],
            explain_standard_plots=training_raw["explain_standard_plots"],
            explain_interactive_plots=training_raw["explain_interactive_plots"],
            explain_shap_enabled=training_raw["explain_shap_enabled"],
            explain_shap_mode=training_raw["explain_shap_mode"],
            explain_j_lens_enabled=training_raw["explain_j_lens_enabled"],
            explain_j_lens_intervention_fraction=training_raw[
                "explain_j_lens_intervention_fraction"
            ],
            explain_case_study_top_k=training_raw["explain_case_study_top_k"],
            explain_regime_analysis=training_raw["explain_regime_analysis"],
            explain_fold_stability=training_raw["explain_fold_stability"],
            explain_umap_enabled=training_raw["explain_umap_enabled"],
            explain_umap_max_points=training_raw["explain_umap_max_points"],
            explain_umap_max_projections=training_raw["explain_umap_max_projections"],
            explain_umap_n_neighbors=training_raw["explain_umap_n_neighbors"],
            explain_umap_min_dist=training_raw["explain_umap_min_dist"],
            explain_cross_asset_enabled=training_raw["explain_cross_asset_enabled"],
            explain_cross_asset_max_sources=training_raw[
                "explain_cross_asset_max_sources"
            ],
            explain_cross_asset_max_targets=training_raw[
                "explain_cross_asset_max_targets"
            ],
            explain_cross_asset_top_edges=training_raw["explain_cross_asset_top_edges"],
            explain_cross_asset_source_chunk_size=training_raw[
                "explain_cross_asset_source_chunk_size"
            ],
            explain_cross_asset_max_repeated_rows=training_raw[
                "explain_cross_asset_max_repeated_rows"
            ],
            explain_cross_asset_perturb_scale=training_raw[
                "explain_cross_asset_perturb_scale"
            ],
            explain_cross_asset_shocks=training_raw["explain_cross_asset_shocks"],
            explain_cross_asset_attention_flow=training_raw[
                "explain_cross_asset_attention_flow"
            ],
            explain_cross_asset_attention_capture_rows=training_raw[
                "explain_cross_asset_attention_capture_rows"
            ],
            explain_cross_asset_validated_transmission=training_raw[
                "explain_cross_asset_validated_transmission"
            ],
            explain_cross_asset_role_embedding=training_raw[
                "explain_cross_asset_role_embedding"
            ],
            explain_cross_asset_graph_backend=training_raw[
                "explain_cross_asset_graph_backend"
            ],
            explain_cross_asset_graph_benchmark_min_edges=training_raw[
                "explain_cross_asset_graph_benchmark_min_edges"
            ],
            explain_cross_asset_graph_explainability=training_raw[
                "explain_cross_asset_graph_explainability"
            ],
            explain_cross_asset_graph_betweenness_max_vertices=training_raw[
                "explain_cross_asset_graph_betweenness_max_vertices"
            ],
            explain_cross_asset_graph_plot_max_nodes=training_raw[
                "explain_cross_asset_graph_plot_max_nodes"
            ],
            table_output_format=training_raw["table_output_format"],
            save_daily_weights_table=training_raw["save_daily_weights_table"],
            save_integer_share_daily_weights_table=training_raw[
                "save_integer_share_daily_weights_table"
            ],
            save_integer_share_holdings_table=training_raw[
                "save_integer_share_holdings_table"
            ],
            backtest_artifact_compression=training_raw["backtest_artifact_compression"],
            save_best_val_artifacts=training_raw["save_best_val_artifacts"],
            save_best_val_fold_artifacts=training_raw["save_best_val_fold_artifacts"],
            save_best_val_fold_plots=training_raw["save_best_val_fold_plots"],
            postprocess_benchmark_after_fold=training_raw[
                "postprocess_benchmark_after_fold"
            ],
            postprocess_benchmark_after_best_val=training_raw[
                "postprocess_benchmark_after_best_val"
            ],
            postprocess_benchmark_split=training_raw["postprocess_benchmark_split"],
            postprocess_benchmark_activations=training_raw[
                "postprocess_benchmark_activations"
            ],
            postprocess_benchmark_thresholds=training_raw[
                "postprocess_benchmark_thresholds"
            ],
            postprocess_benchmark_rank_metric=training_raw[
                "postprocess_benchmark_rank_metric"
            ],
            postprocess_benchmark_plot_metrics=training_raw[
                "postprocess_benchmark_plot_metrics"
            ],
            postprocess_benchmark_plot_top_n=training_raw[
                "postprocess_benchmark_plot_top_n"
            ],
            postprocess_benchmark_backtest_compile=training_raw[
                "postprocess_benchmark_backtest_compile"
            ],
            postprocess_benchmark_max_rows=training_raw[
                "postprocess_benchmark_max_rows"
            ],
            postprocess_benchmark_strict=training_raw["postprocess_benchmark_strict"],
            cache_train_tensors_on_gpu=training_raw["cache_train_tensors_on_gpu"],
            cache_eval_tensors_on_gpu=training_raw["cache_eval_tensors_on_gpu"],
            cache_train_features_in_amp_dtype=training_raw[
                "cache_train_features_in_amp_dtype"
            ],
            learning_rate=training_raw["learning_rate"],
            optimizer_name=training_raw["optimizer_name"],
            optimizer_options=training_raw["optimizer_options"],
            sharpness_mode=training_raw["sharpness_mode"],
            sharpness_radius=training_raw["sharpness_radius"],
            sharpness_alpha=training_raw["sharpness_alpha"],
            enable_lr_scheduler=training_raw["enable_lr_scheduler"],
            lr_scheduler=training_raw["lr_scheduler"],
            lr_scheduler_t_max=training_raw["lr_scheduler_t_max"],
            lr_scheduler_eta_min=training_raw["lr_scheduler_eta_min"],
            lr_scheduler_warmup_steps=training_raw["lr_scheduler_warmup_steps"],
            lr_scheduler_step_size=training_raw["lr_scheduler_step_size"],
            lr_scheduler_gamma=training_raw["lr_scheduler_gamma"],
            lr_scheduler_patience=training_raw["lr_scheduler_patience"],
            lr_scheduler_threshold=training_raw["lr_scheduler_threshold"],
            weight_decay=training_raw["weight_decay"],
            grad_clip_norm=training_raw["grad_clip_norm"],
            finite_check_interval_steps=training_raw["finite_check_interval_steps"],
            checkpoint_finite_check=training_raw["checkpoint_finite_check"],
            loss_type=training_raw["loss_type"],
            mlp=MLPModelConfig(**training_raw["mlp"]),
            ft_transformer=FTTransformerModelConfig(**training_raw["ft_transformer"]),
            tabular_resnet=TabularResNetModelConfig(**training_raw["tabular_resnet"]),
            multi_stock_tcn=MultiStockTCNModelConfig(**training_raw["multi_stock_tcn"]),
            efficient_tcn_tabular_set_portfolio=EfficientTCNTabularSetPortfolioModelConfig(
                **training_raw["efficient_tcn_tabular_set_portfolio"]
            ),
            latent_factor_market_token_portfolio=LatentFactorMarketTokenPortfolioModelConfig(
                **training_raw["latent_factor_market_token_portfolio"]
            ),
            low_rank_market_transformer_portfolio=LowRankMarketTransformerPortfolioModelConfig(
                **training_raw["low_rank_market_transformer_portfolio"]
            ),
            transformer_base_portfolio=TransformerBasePortfolioModelConfig(
                **training_raw["transformer_base_portfolio"]
            ),
            financial_transformer=FinancialTransformerModelConfig(
                **training_raw["financial_transformer"]
            ),
            executable_portfolio_transformer=ExecutablePortfolioTransformerModelConfig(
                **training_raw["executable_portfolio_transformer"]
            ),
            gradient_boosted_portfolio_transformer=GradientBoostedPortfolioTransformerConfig(
                **training_raw["gradient_boosted_portfolio_transformer"]
            ),
            bottleneck_portfolio_autoencoder=BottleneckPortfolioAutoencoderConfig(
                **training_raw["bottleneck_portfolio_autoencoder"]
            ),
            tcn_hybrid_tabular_resnet=TCNHybridTabularResNetModelConfig(
                **training_raw["tcn_hybrid_tabular_resnet"]
            ),
            temporal_tabular_resnet=TemporalTabularResNetModelConfig(
                **training_raw["temporal_tabular_resnet"]
            ),
            cross_sectional_temporal_portfolio_model=CrossSectionalTemporalPortfolioModelConfig(
                **training_raw["cross_sectional_temporal_portfolio_model"]
            ),
            multitask_loss=MultitaskLossConfig(**training_raw["multitask_loss"]),
            factor_generalization_loss=FactorGeneralizationLossConfig(
                **training_raw["factor_generalization_loss"]
            ),
            portfolio_autoencoder_loss=PortfolioAutoencoderLossConfig(
                **training_raw["portfolio_autoencoder_loss"]
            ),
            lightgbm=LightGBMModelConfig(**training_raw["lightgbm"]),
            xgboost=XGBoostModelConfig(**training_raw["xgboost"]),
            classical=ClassicalModelConfig(**training_raw["classical"]),
        ),
        evaluation=EvaluationConfig(**raw["evaluation"]),
    )
