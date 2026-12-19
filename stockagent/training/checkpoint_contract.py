"""Canonical checkpoint semantics shared by training and deployment.

This module owns checkpoint schema construction/validation and ordered panel
universe alignment. It intentionally has no dependency on trainer orchestration.
"""

from __future__ import annotations

import csv
import hashlib
import importlib.metadata
import json
import os
from dataclasses import asdict
from functools import partial
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
import torch

from stockagent.backtest.simulator import CANONICAL_BACKTEST_CONTRACT_VERSION
from stockagent.backtest.crypto_perpetual import (
    CRYPTO_PERPETUAL_ANNOUNCED_EXIT_BACKTEST_CONTRACT_VERSION,
    CRYPTO_PERPETUAL_BACKTEST_CONTRACT_VERSION,
    CRYPTO_PERPETUAL_BACKWARD_CONTRACT_VERSION,
)
from stockagent.backtest.tw_execution import (
    TW_CARRYING_EXECUTION_MODES,
    TW_STOCK_EXECUTION_MODES,
    normalize_execution_mode,
)
from stockagent.backtest.tw_index_futures import (
    TW_INDEX_FUTURES_DAY_BACKTEST_CONTRACT_VERSION,
    TW_INDEX_FUTURES_TRAINING_GRADIENT_CONTRACT_VERSION,
)
from stockagent.backtest.tw_index_derivatives_day import (
    TW_INDEX_DERIVATIVES_DAY_BACKTEST_CONTRACT_VERSION,
)
from stockagent.backtest.tw_futures_portfolio import (
    TW_FUTURES_PORTFOLIO_INTEGER_RECOVERABLE_TRAINING_SURROGATE,
    TW_FUTURES_PORTFOLIO_INTEGER_TRAINING_FORWARD,
    TW_FUTURES_PORTFOLIO_INTEGER_TRAINING_SURROGATE,
)
from stockagent.config import ExperimentConfig, FUTURES_MARKET_GROWTH_OBJECTIVES
from stockagent.training.optimizer_config import optimizer_checkpoint_fields, sharpness_checkpoint_fields
from stockagent.training.finite_checks import (
    TRAJECTORY_DEVICE_FINITE_GUARD_ABI, trajectory_device_finite_guard_enabled,
)
from stockagent.data.panel import PanelData, _TIFRS_MAX_CARRY_DAYS
from stockagent.data.tw_index_derivatives_day import (
    TAIFEX_DERIVATIVE_CANDIDATE_CONTRACT_VERSION,
    TAIFEX_DERIVATIVE_SHORT_CANDIDATE_CONTRACT_VERSION,
    TAIFEX_INDEX_DERIVATIVE_ACTION_COUNT_V4,
)
from stockagent.data.tw_day_trade_execution import (
    DAY_TRADE_MINUTE_EXECUTION_CONTRACT_VERSION,
    DAY_TRADE_MINUTE_EXECUTION_POLICY_FULL_VOLUME,
    DAY_TRADE_MINUTE_SOURCE_SCHEMA_VERSION,
)
from stockagent.data.tw_listing_admission import regular_market_admission_contract
from stockagent.data.panel_cache import array_content_fingerprint
from stockagent.data.walkforward import (
    WalkForwardFold, normalize_lookback_context, year_boundary_offset_sessions,
)
from stockagent.models.factory import _feature_indices_from_patterns
from stockagent.models.transformer_base_portfolio import (
    TransformerBasePortfolioModel,
    _normalize_ffn_type,
    _normalize_norm_type,
)
from stockagent.portfolio_contract import (
    normalize_portfolio_activation,
    normalize_portfolio_mode,
    normalize_portfolio_output_mode,
)


def day_trade_training_episode_contract(config: ExperimentConfig) -> str:
    """Keep calendar checkpoints stable; bind opted-in accounts to split periods."""
    if year_boundary_offset_sessions(config):
        return "observed_session_shifted_fresh_capital_v1"
    return "calendar_year_first_session_fresh_capital_v2"


def _normalize_risk_objective(loss_type: str) -> str:
    objective = str(loss_type).strip().lower()
    if objective in {
        "sharpe",
        "sharp",
        "sharpck",
        "sharpe_ratio",
        "sortino",
        *FUTURES_MARKET_GROWTH_OBJECTIVES,
        "trajectory_sharpe",
        "trajectory_return",
        "trajectory_sortino",
        "trajectory_mdd",
        "trajectory_calmar",
        "trajectory_pcgrad_return",
        "trajectory_mgda_return",
        "trajectory_pcgrad_parameter",
        "trajectory_mgda_parameter",
        "trajectory_mgda_l2_parameter",
        "trajectory_mgda_l2_return",
        "trajectory_config_l2_parameter",
        "trajectory_dibs_l2_1_parameter",
        "trajectory_dibs_l2_5_parameter",
        "trajectory_upgrad_log_l2_parameter",
        "log_utility",
        "log_util",
        "kelly",
        "growth",
        "mean_log_return",
        "rank",
        "rank_ic",
        "ic",
        "multitask_rank_ic",
        "pure_rank",
        "rank_only",
        "score_rank",
        "excess_cvar_drawdown",
        "cvar",
        "cvar_drawdown",
        "excess_cvar",
        "outperformance_risk_budget",
        "outperformance_budget",
        "outperformance_first",
        "factor_generalization",
        "factor",
        "factor_ic",
        "characteristic_factor",
        "portfolio_autoencoder",
        "bottleneck_portfolio_autoencoder",
        "autoencoder_portfolio",
    }:
        if objective in {"bottleneck_portfolio_autoencoder", "autoencoder_portfolio"}:
            return "portfolio_autoencoder"
        if objective in {"factor", "factor_ic", "characteristic_factor"}:
            return "factor_generalization"
        if objective in {"rank", "ic", "multitask_rank_ic"}:
            return "rank_ic"
        if objective in {"rank_only", "score_rank"}:
            return "pure_rank"
        if objective in {"sharp", "sharpck", "sharpe_ratio"}:
            return "sharpe"
        if objective in {"log_util", "kelly", "growth", "mean_log_return"}:
            return "log_utility"
        if objective in {"cvar", "cvar_drawdown", "excess_cvar"}:
            return "excess_cvar_drawdown"
        if objective in {"outperformance_budget", "outperformance_first"}:
            return "outperformance_risk_budget"
        return objective
    return "sharpe"


def _normalized_model_name(model_name: str) -> str:
    return model_name.strip().lower().replace("-", "_")


def _is_tree_model_name(model_name: str) -> bool:
    normalized = _normalized_model_name(model_name)
    return normalized in {"lightgbm", "lgbm", "xgboost", "xgb", "classical"}


def _stable_fingerprint(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _array_content_fingerprint(value: np.ndarray | None) -> dict[str, Any]:
    return array_content_fingerprint(value)


def _panel_array_content_fingerprint(
    panel: PanelData,
    name: str,
    value: np.ndarray | None,
) -> dict[str, Any]:
    """Reuse an immutable cache-generation digest when its ABI still matches."""

    cached = getattr(panel, "content_fingerprints", None)
    cached_value = None if not isinstance(cached, Mapping) else cached.get(name)
    if isinstance(cached_value, Mapping):
        if value is None:
            if cached_value.get("present") is False:
                return dict(cached_value)
        else:
            array = value if getattr(value, "_stockagent_factorized_features", False) else np.asarray(value)
            if (
                cached_value.get("present") is True
                and cached_value.get("shape") == [int(size) for size in array.shape]
                and cached_value.get("dtype") == str(array.dtype)
                and isinstance(cached_value.get("sha256"), str)
            ):
                return dict(cached_value)
    return _array_content_fingerprint(value)


_TEMPORAL_BASIS_MODEL_CONFIG_FIELDS = (
    "temporal_basis_families",
    "temporal_basis_components",
    "temporal_basis_components_by_family",
    "temporal_basis_novelty_threshold",
    "temporal_basis_input",
)


def _project_temporal_basis_model_config(
    values: Mapping[str, Any],
) -> dict[str, Any]:
    """Keep disabled model branches compatible with pre-feature checkpoints."""

    projected = dict(values)
    if projected.get("decision_rate_mode", "off") == "off":
        projected.pop("decision_rate_mode", None)
    else:
        from stockagent.models.decision_rate import ABI, PROFILES, SPAN
        projected["decision_rate_contract"] = {
            "abi": ABI, "profile": list(PROFILES[projected["decision_rate_mode"]]),
        }
        if projected["decision_rate_mode"] in SPAN:
            from stockagent.models.causal_envelope import CONTRACT
            projected["decision_rate_contract"].update(CONTRACT, horizon=SPAN[projected["decision_rate_mode"]])
            if projected["decision_rate_mode"].startswith("jepa_"):
                from stockagent.models.market_jepa import CONTRACT as JEPA_CONTRACT
                projected["decision_rate_contract"]["jepa"] = dict(JEPA_CONTRACT)
            if projected["decision_rate_mode"].startswith("state_"):
                from stockagent.models.decision_control import control_contract
                projected["decision_rate_contract"].update(
                    control=control_contract(projected["decision_rate_mode"]), selection="unquantized")
    if projected.get("adaptive_market_manifest_path") is None:
        projected.pop("adaptive_market_manifest_path", None)
        projected.pop("adaptive_market_manifest_sha256", None)
    else:
        from stockagent.data.adaptive_market import CONTRACT as ADAPTIVE_CONTRACT
        projected["adaptive_information_contract"] = ADAPTIVE_CONTRACT
    if projected.get("futures_margin_price_manifest_path") is None:
        projected.pop("futures_margin_price_manifest_path",None)
        projected.pop("futures_margin_price_manifest_sha256",None)
    else:
        from stockagent.data.futures_margin_price import CONTRACT as MARGIN_PRICE_CONTRACT
        projected["native_observation_and_output_contract"]=MARGIN_PRICE_CONTRACT
    if projected.get("futures_one_lot_manifest_path") is None:
        projected.pop("futures_one_lot_manifest_path",None)
        projected.pop("futures_one_lot_manifest_sha256",None)
    else:
        from stockagent.data.futures_one_lot_value import CONTRACT as LOT_CONTRACT
        projected["native_observation_and_output_contract"]=LOT_CONTRACT
    if projected.get("futures_horizon_manifest_path") is None:
        projected.pop("futures_horizon_manifest_path", None)
        projected.pop("futures_horizon_manifest_sha256", None)
    else:
        from stockagent.data.tw_futures_horizon import CONTRACT as HORIZON_CONTRACT
        projected["futures_horizon_contract"] = HORIZON_CONTRACT
    if not projected.get("futures_hierarchy_initial_gain", 0.0):
        projected.pop("futures_hierarchy_initial_gain", None)
    if projected.get("futures_hierarchy_mode","off")=="off":
        for field in ("futures_hierarchy_mode","futures_hierarchy_manifest_path","futures_hierarchy_manifest_sha256"):
            projected.pop(field,None)
    else:
        projected["futures_hierarchy_contract"]="tw_futures_native_feature_hierarchy_v1"
    if projected.get("futures_market_only_score_mode", "off") == "off":
        projected.pop("futures_market_only_score_mode", None)
    if projected.get("futures_market_gross_budget", "full") == "full":
        projected.pop("futures_market_gross_budget", None)
    if projected.get("futures_underlying_score", "off") == "off":
        projected.pop("futures_underlying_score", None)
    else:
        projected["futures_underlying_score_contract"] = "dated_link_equal_issuer_score_budget_v1"
    from stockagent.data.tw_futures_issuer_route import CONTRACT, ROUTED_SCORE_MODES
    route_mode = projected.get("futures_underlying_score")
    if route_mode in ROUTED_SCORE_MODES:
        projected["futures_underlying_score_contract"] = (
            CONTRACT if route_mode == "own_preferred" else "convex_issuer_score_allocation_v1"
        )
    else:
        projected.pop("futures_issuer_route_path", None)
        projected.pop("futures_issuer_route_sha256", None)
    if projected.get("futures_reference_return_basis", "prior_trade") == "prior_trade":
        projected.pop("futures_reference_return_basis", None)
    else:
        projected["futures_reference_close_contract"] = "observed_open_previous_exchange_session_traded_close_v1"
    if projected.get("futures_net_notional_cap") is None:
        projected.pop("futures_net_notional_cap", None)
    else:
        projected["futures_net_notional_projection_contract"] = (
            "prior_notional_orthogonal_net_cap_then_margin_budget_downscale_v1")
    if projected.get("futures_beta_notional_cap") is None:
        projected.pop("futures_beta_notional_cap", None)
    else:
        projected["futures_beta_notional_projection_contract"] = (
            "prior_tx_simple_return_ols_shrunk8_beta_cap_then_margin_budget_downscale_v1")
    if projected.get("portfolio_risk_calibration", "off") == "off":
        projected.pop("portfolio_risk_calibration", None)
    else:
        projected["risk_calibration_contract"] = "identity_frozen_direction_conditional_risk_odds_v1"
    if not int(projected.get("factorized_frozen_encoder_cache_bytes", 0)):
        projected.pop("factorized_frozen_encoder_cache_bytes", None)
    else:
        projected["frozen_encoder_cache_contract"] = "owned_frozen_policy_or_encoder_parameters_buffers_mask_source_rows_v2"
    if projected.get("compiled_cross_attention_backend") == "sdpa_explicit":
        projected["sdpa_dispatch_contract"] = "masked_credit_math_only_v2"
    if projected.get("compiled_cross_attention_backend") == "sdpa_padded":
        projected["sdpa_dispatch_contract"] = "masked_credit_aligned_key128_channel16_excludes_cudnn_v1"
    if projected.get("compiled_cross_attention_backend") == "manual_fp32_last":
        projected["last_query_mask_contract"] = "empty_key_mask_zero_credit_v1"
    if projected.get("kernel_attention_backend") in {"flash4", "flash4_temporal"}:
        projected["flash4_unmasked_contract"] = "vendor_forward_backward_custom_op_v2"
    if projected.get("kernel_linear_backend") == "torchao_fp8":
        projected["torchao_padding_contract"] = "neutral_mnk16_crop_full_credit_v2"
    for name, default in {"kernel_norm_backend": "torch", "kernel_linear_backend": "torch",
            "kernel_swiglu_backend": "torch", "kernel_attention_backend": "torch",
            "kernel_softmax_backend": "torch",
            "compact_projection_compute_dtype": "fp32", "factorized_compile_autotune": False,
            "factorized_cuda_graphs": False, "factorized_portfolio_cuda_graphs": False,
            "factorized_relaxed_precision_casts": False,
            "factorized_encoder_force_retention": False,
            "factorized_encoder_packet_cache": True, "fused_swiglu_projection": False}.items():
        if projected.get(name, default) == default:
            projected.pop(name, None)
        else:
            projected["training_kernel_contract"] = "explicit_training_kernel_dispatch_v1"
    if not projected.get("temporal_basis_disabled_families"):
        # Empty is the historical all-paths-enabled forward and adds neither
        # parameters nor behavior.  Keep completed pre-switch checkpoints
        # loadable; non-empty ablations remain explicit semantic contracts.
        projected.pop("temporal_basis_disabled_families", None)
    if bool(projected.get("use_execution_context_features", True)):
        # Learned execution-context conditioning predates its ablation switch.
        # Omit the enabled/default value so existing executable-transformer
        # checkpoints keep their exact semantic fingerprint; only the disabled
        # architecture is a new explicit contract.
        projected.pop("use_execution_context_features", None)
    if not projected.get("temporal_basis_families"):
        for field_name in _TEMPORAL_BASIS_MODEL_CONFIG_FIELDS:
            projected.pop(field_name, None)
    else:
        if not projected.get("temporal_basis_components_by_family"):
            # The new per-family reduction is opt-in. Keep existing multi-basis
            # checkpoint fingerprints unchanged while the map is empty.
            projected.pop("temporal_basis_components_by_family", None)
            projected.pop("temporal_basis_novelty_threshold", None)
        if str(projected.get("temporal_basis_input", "embedded")) == "embedded":
            # Preserve pre-option basis checkpoint fingerprints.  Embedded is the
            # historical behavior and does not alter parameters or the forward path.
            projected.pop("temporal_basis_input", None)
    if not bool(projected.get("temporal_basis_algebraic_contraction", False)):
        # The disabled value is the historical AMP operation order. Omit the
        # post-feature field so old checkpoints keep their fingerprint; an
        # enabled contraction remains explicit and owns a fresh trajectory.
        projected.pop("temporal_basis_algebraic_contraction", None)
    if not bool(projected.get("temporal_basis_fp32_contraction",False)):
        projected.pop("temporal_basis_fp32_contraction",None)
    else:
        projected["factorized_compiled_precision_contract"] = "fp32_basis_operation_dtype_v2"
    if not bool(projected.get("temporal_blocks_fp32", False)):
        projected.pop("temporal_blocks_fp32", None)
    else:
        projected["temporal_block_precision_contract"] = "fp32_temporal_blocks_v1"
    if not bool(projected.get("portfolio_blocks_fp32", False)):
        projected.pop("portfolio_blocks_fp32", None)
    else:
        projected["portfolio_block_precision_contract"] = "fp32_compact_attention_allocation_v1"
    if not bool(projected.get("candle_projection_fp32", False)):
        projected.pop("candle_projection_fp32", None)
    else:
        projected["candle_projection_precision_contract"] = "fp32_full_feature_joint_stem_v1"
    if not bool(projected.get("factorized_compact_projection", False)):
        projected.pop("factorized_compact_projection", None)
    else:
        projected["factorized_compact_projection_contract"] = "full_layernorm_affine_zero_column_contraction_v2"
    if not int(projected.get("factorized_compact_stream_chunk_bytes", 0)):
        projected.pop("factorized_compact_stream_chunk_bytes", None)
    else:
        projected["factorized_compact_stream_contract"] = "bounded_logical_width_stock_stream_v1"
    if not bool(projected.get("factorized_sparse_projection", False)):
        projected.pop("factorized_sparse_projection", None)
        projected.pop("factorized_sparse_cache_bytes", None)
    else:
        from stockagent.models.factorized_sparse_projection import FORWARD_CONTRACT, sparse_adjoint_contract
        from stockagent.data.factorized_sparse_rows import SPARSE_ROW_CONTRACT
        if SPARSE_ROW_CONTRACT != "full_schema_csr_affine_stable_date_view_gpu_resident_v3":
            raise RuntimeError("sparse model/source date-view contract mismatch")
        projected["factorized_sparse_projection_contract"] = FORWARD_CONTRACT
        if (adjoint := sparse_adjoint_contract()) is not None:
            projected["factorized_sparse_adjoint_contract"] = adjoint
    if int(projected.get("feature_bottleneck_dim", 0) or 0) == 0:
        # Zero is the historical direct-input architecture.  Omit the disabled
        # post-schema field so merely upgrading the runtime cannot invalidate
        # an otherwise identical model/checkpoint contract.
        projected.pop("feature_bottleneck_dim", None)
    if int(projected.get("feature_svd_components", 0) or 0) == 0:
        for name in ("feature_svd_components", "feature_svd_analysis_components",
                     "feature_svd_oversampling", "feature_svd_power_iterations", "feature_svd_seed"):
            projected.pop(name, None)
    else:
        projected["feature_svd_contract"] = "training_only_rms_uncentered_feature_svd_v1"
    if not bool(projected.get("causal_feature_rms_normalization", False)):
        # The disabled branch is the exact historical forward: no scale or
        # active-mask buffers are consulted. Keep the shared threshold/epsilon
        # when the futures normalizer still consumes them; otherwise omit these
        # defaults to preserve older inference checkpoints.
        projected.pop("causal_feature_rms_normalization", None)
        if not bool(projected.get("futures_feature_rms_normalization", False)):
            projected.pop("causal_feature_min_active_dates", None)
            projected.pop("causal_feature_scale_epsilon", None)
    if str(projected.get("causal_feature_compression", "none")) == "none":
        # A disabled compression is the exact historical feature path.
        projected.pop("causal_feature_compression", None)
        projected.pop("causal_feature_compression_patterns", None)
    if not bool(projected.get("causal_feature_window_rms_normalization", False)):
        projected.pop("causal_feature_window_rms_normalization", None)
    for field_name in (
        "futures_denomination_aware_output",
        "futures_current_open_feature",
        "futures_feature_rms_normalization",
        "futures_flat_action_initialization",
        "futures_notional_score_coordinates",
        "futures_margin_amount_context",
        "futures_causal_account_policy",
        "futures_residual_signal_context",
    ):
        if not bool(projected.get(field_name, False)):
            # These futures-only branches were added after the cash-equity
            # checkpoints.  A disabled value neither adds parameters nor
            # changes their forward path, so it must not invalidate every
            # pre-existing non-futures checkpoint.  Enabled branches remain
            # explicit and therefore keep their own strict fingerprints.
            projected.pop(field_name, None)
    if projected.get("futures_account_state_feedback", True):
        # The default retains the original head and checkpoint fingerprint.
        projected.pop("futures_account_state_feedback", None)
    if projected.get("futures_denomination_hard_projection") is None:
        # None preserves the historical behavior: hard model-side projection is
        # active exactly when denomination-aware output is active.
        projected.pop("futures_denomination_hard_projection", None)
    if projected.get("futures_joint_market_tokens", 4) == 4:
        # This was a constructor constant before it became an experiment key.
        # Preserve exact old fingerprints at four; other shapes cannot resume.
        projected.pop("futures_joint_market_tokens", None)
    if int(projected.get("daily_context_layers", 0) or 0) == 0:
        # These controls have no parameters or forward-path effect until the
        # daily-context branch has at least one layer.  Omitting them preserves
        # model fingerprints written before the disabled branch was added,
        # while an enabled branch remains part of the strict model contract.
        projected.pop("daily_context_layers", None)
        projected.pop("daily_context_lookback", None)
        projected.pop("daily_context_pooling", None)
    if str(projected.get("futures_action_mode", "independent")) == "independent":
        # The field post-dates the original 18-independent-action model.  Its
        # disabled/default value has no parameter or forward-path effect, so
        # omit it to keep those checkpoints loadable.  The directional mode is
        # retained and therefore owns a distinct strict model fingerprint.
        projected.pop("futures_action_mode", None)
        projected.pop("futures_exposure_activation", None)
        projected.pop("futures_allocation_logit_scale", None)
        projected.pop("futures_allocation_temperature", None)
        projected.pop("futures_require_joint_context", None)
    else:
        # Omit historical directional defaults so checkpoints written before
        # these controls existed retain the same strict fingerprint.  Every
        # non-default anti-saturation setting remains explicit in the model
        # contract and therefore requires a fresh optimizer trajectory.
        if str(projected.get("futures_exposure_activation", "tanh")) == "tanh":
            projected.pop("futures_exposure_activation", None)
        if float(projected.get("futures_allocation_logit_scale", 0.0)) == 0.0:
            projected.pop("futures_allocation_logit_scale", None)
        if float(projected.get("futures_allocation_temperature", 1.0)) == 1.0:
            projected.pop("futures_allocation_temperature", None)
        if not bool(projected.get("futures_require_joint_context", False)):
            projected.pop("futures_require_joint_context", None)
    return projected


def _factorized_input_graph_contract(config: ExperimentConfig) -> str:
    model = config.training.financial_transformer
    if bool(getattr(model, "factorized_sparse_projection", False)):
        if (bool(getattr(model, "factorized_cuda_graphs", False))
                or bool(getattr(model, "factorized_portfolio_cuda_graphs", False))):
            return "compiled_partition_resident_csr_owned_accumulated_leaf_gradients_abi_v11"
        return "compiled_partition_resident_csr_stem_narrow_temporal_abi_v10"
    from stockagent.models.factorized_input import factorized_head_backend_contract
    if factorized_head_backend_contract(model) != "inductor_v1":
        # Never resume an optimizer produced by the faulty narrow-head
        # Inductor adjoint, even when model dimensions and data are unchanged.
        return "compiled_partition_sm12_narrow_fp32_head_only_aligned_sdpa_adjoint_abi_v9"
    if bool(getattr(model, "factorized_compact_projection", False)):
        if int(getattr(model, "factorized_compact_stream_chunk_bytes", 0)):
            return "compiled_partition_full_affine_bounded_stream_abi_v6"
        return "compiled_partition_full_affine_compact_static_abi_v5"
    if (config.training.model_name == "financial_transformer"
            and not model.temporal_basis_families
            and not model.feature_svd_components
            and (model.temporal_blocks_fp32 or model.portfolio_blocks_fp32)):
        return "compiled_partition_direct_precision_casts_v2"
    return "compiled_partition_no_ddp_resplit_v1"


def _configuration_fingerprint_snapshot(config: ExperimentConfig) -> dict[str, Any]:
    """Return a semantic config snapshot while omitting disabled new branches."""

    snapshot = asdict(config)
    if not snapshot["trading"]["tw_day_trade_short_limit_up_penalty_rate"]:
        # The disabled stress-cost branch must preserve historical identities.
        snapshot["trading"].pop("tw_day_trade_short_limit_up_penalty_rate")
    if snapshot["trading"]["tw_futures_holiday_account_dates_source"] is None:
        snapshot["trading"].pop("tw_futures_holiday_account_dates_source")
    if snapshot["trading"]["tw_futures_holiday_valuation_source"] is None:
        snapshot["trading"].pop("tw_futures_holiday_valuation_source")
    if snapshot["trading"]["tw_futures_feature_history_contract"] is None:
        # Preserve existing configuration identities when history is disabled.
        snapshot["trading"].pop("tw_futures_feature_history_contract")
    if snapshot["trading"]["tw_futures_existing_source_clock_sha256"] is None:
        snapshot["trading"].pop("tw_futures_existing_source_clock_sha256")
    if snapshot["trading"]["tw_futures_portfolio_integer_commission_contract"] is None:
        snapshot["trading"].pop("tw_futures_portfolio_integer_commission_contract")
    if not snapshot["training"]["early_stopping_reference_epochs"]:
        snapshot["training"].pop("early_stopping_reference_epochs")
    if snapshot["training"]["sharpness_mode"] == "none":
        for key in ("sharpness_mode", "sharpness_radius", "sharpness_alpha"):
            snapshot["training"].pop(key)
    # A disabled infer-only source binding must not change historical training
    # configuration fingerprints. An enabled binding remains explicit in the
    # runtime snapshot; the executor records its actual content receipts too.
    if snapshot["data"]["day_trade_inference_public_feature_path"] is None:
        snapshot["data"].pop("day_trade_inference_public_feature_path")
    if snapshot["training"]["ddp_broadcast_buffers"]:
        snapshot["training"].pop("ddp_broadcast_buffers")
    if snapshot["training"]["ddp_trajectory_gradient_sync"] == "batch":
        snapshot["training"].pop("ddp_trajectory_gradient_sync")
    if snapshot["training"]["futures_mgda_refresh_interval"] == 1:
        snapshot["training"].pop("futures_mgda_refresh_interval")
    for key in ("futures_recurrent_fusion", "futures_policy_implicit_entmax_backward", "futures_mgda_record_log_gradient",
                "futures_replay_recorded_market_packet"):
        if not snapshot["training"][key]:
            snapshot["training"].pop(key)
    if not snapshot["training"]["day_trade_annual_episode_sharding"]:
        snapshot["training"].pop("day_trade_annual_episode_sharding")
        snapshot["training"].pop("day_trade_annual_episode_world_size")
    if config.training.model_name == "financial_transformer":
        model = config.training.financial_transformer
        backends = {model.kernel_norm_backend, model.kernel_linear_backend,
            model.kernel_swiglu_backend, model.kernel_attention_backend, model.kernel_softmax_backend}
        packages = set()
        if any(name.startswith("quack") for name in backends):
            packages.update(("quack-kernels", "nvidia-cutlass-dsl"))
        if "liger" in backends:
            packages.update(("liger-kernel", "triton"))
        if any(name.startswith("flash4") for name in backends):
            packages.update(("flash-attn-4", "nvidia-cutlass-dsl"))
        if "torchao_fp8" in backends:
            packages.update(("torchao", "triton"))
        if "deepgemm_bf16" in backends:
            packages.add("deep-gemm")
        if backends.intersection(("te_fp8", "te_nvfp4")):
            packages.add("transformer-engine")
        versions = {}
        for package in sorted(packages):
            try:
                versions[package] = importlib.metadata.version(package)
            except importlib.metadata.PackageNotFoundError:
                # Config inspection is useful before optional installation;
                # execution itself still requires the package without fallback.
                versions[package] = "not-installed"
        if versions:
            snapshot["training"]["financial_transformer"]["kernel_package_versions"] = versions
    # Bit-preserving CPU/CUDA reconstruction changes transport scheduling,
    # not observations, shapes, graph arithmetic or the optimizer trajectory.
    # Exact runtime/config/source receipts still record the selected mode.
    snapshot["data"].pop("factorized_transfer_mode", None)
    # Decoded immutable FP32 LRU size only changes repeated I/O/decompression.
    # Keep the budget in runtime receipts, not the semantic optimizer ABI.
    snapshot["data"].pop("factorized_host_cache_bytes", None)
    # Activation retention changes storage/recomputation, not the compiled
    # encoder mathematics, RNG or optimizer. Exact release/config receipts
    # retain this executor setting; canonical semantic resume stays unchanged.
    snapshot["training"].pop("factorized_encoder_checkpoint", None)
    if normalize_execution_mode(config.trading.execution_mode) == "tw_day_trade":
        from stockagent.backtest.tw_day_trade_carry import _carry_compile_options
        from stockagent.backtest.tw_day_trade_inventory import INVENTORY_VOLUME_ADJOINT_ABI
        snapshot["training"]["physical_fifo_volume_adjoint_contract"] = INVENTORY_VOLUME_ADJOINT_ABI
        from stockagent.backtest.tw_inventory_scan import inventory_prefix_contract
        prefix = inventory_prefix_contract()
        if prefix is not None:
            snapshot["training"]["physical_fifo_prefix_contract"] = prefix
        from stockagent.backtest.tw_day_trade_graph_transport import packed_session_copy_contract
        transport = packed_session_copy_contract()
        if transport is not None:
            snapshot["training"]["physical_fifo_packed_copy_contract"] = transport
        options = _carry_compile_options()
        default = {"triton.cudagraphs": False, "max_fusion_size": 8,
            "triton.coalesce_tiling_analysis": False}
        if options != default:
            # Compiler fusion can alter rounding and its adjoint. The actual
            # environment is consumed by the shared physical FIFO compiler;
            # retain native/default checkpoint compatibility only at defaults.
            snapshot["training"]["physical_fifo_compile_contract"] = {
                "version": "explicit_physical_fifo_compile_options_v1", "options": options}
        calendar = {name: str(os.environ.get(name, "0")).lower() not in {"0", "false", "off", "no"}
            for name in ("STOCKAGENT_DAY_TRADE_CALENDAR_CACHE", "STOCKAGENT_DAY_TRADE_CALENDAR_COMPILE")}
        if any(calendar.values()):
            snapshot["training"]["physical_fifo_calendar_contract"] = {
                "version": "immutable_cuda_ordinal_and_compiled_restore_v1", "options": calendar}
        if str(os.environ.get("STOCKAGENT_DAY_TRADE_PREPARE_COMPILE", "0")).lower() not in {"0", "false", "off", "no"}:
            snapshot["training"]["physical_fifo_prepare_contract"] = "tensor_gregorian_bucketed_inventory_funding_preparation_v3"
        if str(os.environ.get("STOCKAGENT_DAY_TRADE_FINALIZE_COMPILE", "0")).lower() not in {"0", "false", "off", "no"}:
            snapshot["training"]["physical_fifo_finalize_contract"] = "fused_close_nav_absorbing_default_atomic_commit_fp64_v1"
        if str(os.environ.get("STOCKAGENT_DAY_TRADE_EXPLICIT_GRAPH", "0")).lower() not in {"0", "false", "off", "no"}:
            from stockagent.backtest.tw_day_trade_graph import explicit_carry_graph_contract
            snapshot["training"]["physical_fifo_explicit_graph_contract"] = explicit_carry_graph_contract()
    if not getattr(config.data, "factorized_feature_manifest", ""):
        snapshot["data"].pop("factorized_feature_manifest", None)
    elif config.training.enable_torch_compile:
        # The inner encoder/effective-kernel/head graph must not be split by
        # DDP only during forward: checkpoint recomputation runs outside that
        # wrapper context. Preserve ordinary DDP collectives, and version this
        # compiled reduction/activation schedule for new optimizer runs only.
        snapshot["training"]["factorized_input_graph_contract"] = _factorized_input_graph_contract(config)
    if config.data.tw_futures_denomination_context_basis == "current_open":
        snapshot["data"].pop("tw_futures_denomination_context_basis", None)
    if not config.data.tw_futures_require_prior_capacity:
        snapshot["data"].pop("tw_futures_require_prior_capacity", None)
    if config.data.overnight_decision_time == "13:25":
        snapshot["data"].pop("overnight_decision_time", None)
    if config.data.overnight_1325_missing_price_policy == "reject":
        snapshot["data"].pop("overnight_1325_missing_price_policy", None)
    if not config.trading.tw_overnight_fixed_close_to_open:
        snapshot["trading"].pop("tw_overnight_fixed_close_to_open", None)
    if not config.data.overnight_1325_root:
        snapshot["data"].pop("overnight_1325_root", None)
    trading = snapshot.get("trading")
    if isinstance(trading, dict) and not trading.get("crypto_announced_exit_unlimited_volume", False):
        # Keep every existing experiment's disabled-branch fingerprint intact.
        trading.pop("crypto_announced_exit_unlimited_volume", None)
    if isinstance(trading, dict) and trading.get("tw_stock_futures_day_trade_daily_proxy_before") is None:
        trading.pop("tw_stock_futures_day_trade_daily_proxy_before", None)
    if isinstance(trading, dict) and not trading.get('tw_stock_futures_day_trade_quarantine_dates'):
        trading.pop('tw_stock_futures_day_trade_quarantine_dates', None)
    if isinstance(trading, dict) and not trading.get('tw_stock_futures_day_trade_quarantine_contract_days'):
        trading.pop('tw_stock_futures_day_trade_quarantine_contract_days', None)
    if isinstance(trading, dict) and trading.get('tw_stock_futures_day_trade_corporate_transition_path') is None:
        trading.pop('tw_stock_futures_day_trade_corporate_transition_path', None)
    if isinstance(trading, dict) and trading.get('tw_stock_futures_day_trade_quarantined_carry_policy', 'reject') == 'reject':
        trading.pop('tw_stock_futures_day_trade_quarantined_carry_policy', None)
    training = snapshot.get("training")
    if isinstance(training, dict):
        active_model_name = _normalized_model_name(config.training.model_name)
        if active_model_name != "classical":
            training.pop("classical", None)
        for config_name in (
            "transformer_base_portfolio",
            "financial_transformer",
            "executable_portfolio_transformer",
        ):
            values = training.get(config_name)
            if isinstance(values, Mapping):
                training[config_name] = _project_temporal_basis_model_config(values)
        if active_model_name not in {
            "executable_portfolio_transformer",
            "executable_portfolio_transformer_model",
            "execution_aware_portfolio_transformer",
        }:
            # This model family did not exist in historical checkpoints.  Its
            # inactive default section must not perturb existing experiments.
            training.pop("executable_portfolio_transformer", None)
    return snapshot


def _active_model_config(config: ExperimentConfig) -> dict[str, Any]:
    normalized = _normalized_model_name(config.training.model_name)
    if normalized in {
        "executable_portfolio_transformer",
        "executable_portfolio_transformer_model",
        "execution_aware_portfolio_transformer",
    }:
        return {
            "config_name": "executable_portfolio_transformer",
            "contract_name": "executable_portfolio_transformer",
            "values": _project_temporal_basis_model_config(
                asdict(config.training.executable_portfolio_transformer)
            ),
        }
    if normalized in {
        "cross_sectional_index_derivatives_day",
        "cross_sectional_index_derivatives_day_model",
        "tw_index_derivatives_day",
    }:
        return {
            "config_name": "financial_transformer",
            "contract_name": "cross_sectional_index_derivatives_day",
            "values": _project_temporal_basis_model_config(
                asdict(config.training.financial_transformer)
            ),
        }
    if normalized in {
        "cross_sectional_index_futures",
        "cross_sectional_index_futures_model",
        "tw_index_futures",
    }:
        return {
            "config_name": "transformer_base_portfolio",
            "contract_name": "cross_sectional_index_futures",
            "values": _project_temporal_basis_model_config(
                asdict(config.training.transformer_base_portfolio)
            ),
        }
    if normalized in {
        "cross_sectional_all_futures",
        "cross_sectional_all_futures_model",
        "tw_stock_context_futures_portfolio",
    }:
        from stockagent.models.cross_sectional_all_futures import (
            CROSS_SECTIONAL_ALL_FUTURES_CURRENT_OPEN_MODEL_CONTRACT_VERSION,
            CROSS_SECTIONAL_ALL_FUTURES_EXECUTOR_QUANTIZED_MODEL_CONTRACT_VERSION,
            CROSS_SECTIONAL_ALL_FUTURES_LEGACY_MODEL_CONTRACT_VERSION,
            CROSS_SECTIONAL_ALL_FUTURES_MODEL_CONTRACT_VERSION,
            CROSS_SECTIONAL_ALL_FUTURES_RMS_MODEL_CONTRACT_VERSION,
        )

        return {
            "config_name": "transformer_base_portfolio",
            "contract_name": "cross_sectional_all_futures",
            "contract_version": int(
                CROSS_SECTIONAL_ALL_FUTURES_RMS_MODEL_CONTRACT_VERSION
                if config.training.transformer_base_portfolio.futures_feature_rms_normalization
                else CROSS_SECTIONAL_ALL_FUTURES_EXECUTOR_QUANTIZED_MODEL_CONTRACT_VERSION
                if (
                    config.training.transformer_base_portfolio
                    .futures_current_open_feature
                    and config.training.transformer_base_portfolio
                    .futures_denomination_hard_projection is False
                )
                else CROSS_SECTIONAL_ALL_FUTURES_CURRENT_OPEN_MODEL_CONTRACT_VERSION
                if (
                    config.training.transformer_base_portfolio
                    .futures_current_open_feature
                )
                else CROSS_SECTIONAL_ALL_FUTURES_MODEL_CONTRACT_VERSION
                if (
                    config.training.transformer_base_portfolio
                    .futures_denomination_aware_output
                )
                else CROSS_SECTIONAL_ALL_FUTURES_LEGACY_MODEL_CONTRACT_VERSION
            ),
            "values": _project_temporal_basis_model_config(
                asdict(config.training.transformer_base_portfolio)
            ),
        }
    aliases = {
        "cross_sectional_mlp": "mlp",
        "ft": "ft_transformer",
        "transformer": "ft_transformer",
        "tabresnet": "tabular_resnet",
        "resnet": "tabular_resnet",
        "simple_multi_stock_tcn": "multi_stock_tcn",
        "mean_pool_tcn": "multi_stock_tcn",
        "efficient_tcn_tabular_set_portfolio_model": "efficient_tcn_tabular_set_portfolio",
        "efficient_portfolio": "efficient_tcn_tabular_set_portfolio",
        "lite_isab_portfolio": "efficient_tcn_tabular_set_portfolio",
        "latent_factor_market_token_portfolio_model": "latent_factor_market_token_portfolio",
        "latent_factor_market_token": "latent_factor_market_token_portfolio",
        "lfmt_portfolio": "latent_factor_market_token_portfolio",
        "latent_market_token_portfolio": "latent_factor_market_token_portfolio",
        "low_rank_market_transformer_portfolio_model": "low_rank_market_transformer_portfolio",
        "temporal_latent_factor_market_transformer_portfolio": "low_rank_market_transformer_portfolio",
        "factorized_market_transformer_portfolio": "low_rank_market_transformer_portfolio",
        "market_transformer_portfolio": "low_rank_market_transformer_portfolio",
        "lrmt_portfolio": "low_rank_market_transformer_portfolio",
        "lgbm": "lightgbm",
        "xgb": "xgboost",
        "bottleneck_autoencoder": "bottleneck_portfolio_autoencoder",
        "portfolio_autoencoder": "bottleneck_portfolio_autoencoder",
        "bpae": "bottleneck_portfolio_autoencoder",
        "transformer_base_portfolio_model": "transformer_base_portfolio",
        "flash_transformer_portfolio": "transformer_base_portfolio",
        "scalable_transformer_portfolio": "transformer_base_portfolio",
        "multi_axis_transformer_portfolio": "transformer_base_portfolio",
        "tbp": "transformer_base_portfolio",
        "gradient_boosted_portfolio_transformer_model": "gradient_boosted_portfolio_transformer",
        "gradient_boosted_transformer_portfolio": "gradient_boosted_portfolio_transformer",
        "boosted_portfolio_transformer": "gradient_boosted_portfolio_transformer",
        "boosted_transformer_portfolio": "gradient_boosted_portfolio_transformer",
        "gbpt": "gradient_boosted_portfolio_transformer",
        "cstpm": "cross_sectional_temporal_portfolio_model",
        "portfolio_multitask": "cross_sectional_temporal_portfolio_model",
        "tcn_hybrid": "tcn_hybrid_tabular_resnet",
        "tcn_tabresnet": "tcn_hybrid_tabular_resnet",
        "temporal_resnet": "temporal_tabular_resnet",
        "temporal_tabresnet": "temporal_tabular_resnet",
    }
    candidates = [normalized, aliases.get(normalized, "")]
    for candidate in candidates:
        model_config = getattr(config.training, candidate, None)
        if model_config is not None:
            return {
                "config_name": candidate,
                "values": _project_temporal_basis_model_config(asdict(model_config)),
            }
    raise ValueError(
        f"Cannot resolve active model config for training.model_name={config.training.model_name!r}"
    )


def _active_scheduler_checkpoint_contract(config: ExperimentConfig) -> dict[str, Any]:
    """Fingerprint only the scheduler branch that can affect future optimizer steps."""
    training = config.training
    raw_name = str(training.lr_scheduler or "none").strip().lower().replace("-", "_")
    aliases = {
        "cosine_warmup": "warmup_cosine",
        "linear_warmup_cosine": "warmup_cosine",
        "reduce_on_plateau": "plateau",
        "reduce_lr_on_plateau": "plateau",
    }
    name = aliases.get(raw_name, raw_name)
    enabled = bool(training.enable_lr_scheduler) and name not in {
        "",
        "none",
        "off",
        "false",
        "disabled",
    }
    if name not in {"cosine", "warmup_cosine", "step", "plateau"}:
        enabled = False
    contract: dict[str, Any] = {"enabled": enabled}
    if not enabled:
        return contract

    contract["name"] = name
    if name == "cosine":
        configured_t_max = int(training.lr_scheduler_t_max)
        contract.update(
            {
                "t_max": (
                    configured_t_max
                    if configured_t_max > 0
                    else max(1, int(training.epochs))
                ),
                "t_max_source": "configured" if configured_t_max > 0 else "epochs",
                "eta_min": float(training.lr_scheduler_eta_min),
            }
        )
    elif name == "warmup_cosine":
        configured_total_steps = int(training.lr_scheduler_t_max)
        contract.update(
            {
                "configured_total_steps": max(0, configured_total_steps),
                "derived_epochs": (
                    max(1, int(training.epochs))
                    if configured_total_steps <= 0
                    else None
                ),
                "eta_min": max(0.0, float(training.lr_scheduler_eta_min)),
                "warmup_steps": max(0, int(training.lr_scheduler_warmup_steps)),
                "interval": "step",
            }
        )
    elif name == "step":
        contract.update(
            {
                "step_size": max(1, int(training.lr_scheduler_step_size)),
                "gamma": float(training.lr_scheduler_gamma),
            }
        )
    else:
        contract.update(
            {
                "gamma": float(training.lr_scheduler_gamma),
                "patience": max(1, int(training.lr_scheduler_patience)),
                "threshold": float(training.lr_scheduler_threshold),
                "threshold_mode": "abs",
                "min_lr": max(0.0, float(training.lr_scheduler_eta_min)),
            }
        )
    return contract


def _active_multitask_checkpoint_contract(
    config: ExperimentConfig,
    objective: str,
) -> dict[str, Any]:
    """Return only multitask controls consumed by ``risk_aware_loss`` for this objective."""
    cfg = config.training.multitask_loss
    objective = _normalize_risk_objective(objective)
    if objective == "pure_rank":
        return {"rank_ic_weight": float(cfg.rank_ic_weight)}
    if objective == "rank_ic":
        direction_weight = max(0.0, float(cfg.direction_weight))
        volatility_weight = max(0.0, float(cfg.volatility_regime_weight))
        contract = {
            "rank_ic_weight": float(cfg.rank_ic_weight),
            "direction_weight": direction_weight,
            "volatility_regime_weight": volatility_weight,
        }
        if volatility_weight > 0.0:
            contract.update(
                {
                    "regime_up_threshold": float(cfg.regime_up_threshold),
                    "regime_down_threshold": float(cfg.regime_down_threshold),
                }
            )
        return contract
    if objective == "factor_generalization":
        # The factor objective consumes these two target-regime thresholds even
        # though its remaining weights live in factor_generalization_loss.
        if (
            float(config.training.factor_generalization_loss.regime_stability_weight)
            > 0.0
        ):
            return {
                "regime_up_threshold": float(cfg.regime_up_threshold),
                "regime_down_threshold": float(cfg.regime_down_threshold),
            }
        return {}
    if objective == "portfolio_autoencoder":
        return {}

    volatility_weight = max(0.0, float(cfg.volatility_regime_weight))
    contract = {
        "return_rank_ic_weight": max(0.0, float(cfg.return_rank_ic_weight)),
        "direction_weight": max(0.0, float(cfg.direction_weight)),
        "volatility_regime_weight": volatility_weight,
        "concentration_weight": max(0.0, float(cfg.concentration_weight)),
        "net_exposure_weight": max(0.0, float(cfg.net_exposure_weight)),
    }
    if volatility_weight > 0.0:
        contract.update(
            {
                "regime_up_threshold": float(cfg.regime_up_threshold),
                "regime_down_threshold": float(cfg.regime_down_threshold),
            }
        )
    return contract


def _active_factor_loss_checkpoint_contract(config: ExperimentConfig) -> dict[str, Any]:
    cfg = config.training.factor_generalization_loss
    contract: dict[str, Any] = {
        "slope_tstat_weight": max(0.0, float(cfg.slope_tstat_weight)),
        "rank_ic_weight": max(0.0, float(cfg.rank_ic_weight)),
        "factor_sharpe_weight": max(0.0, float(cfg.factor_sharpe_weight)),
        "block_stability_weight": max(0.0, float(cfg.block_stability_weight)),
        "regime_stability_weight": max(0.0, float(cfg.regime_stability_weight)),
        "consistency_weight": max(0.0, float(cfg.consistency_weight)),
        "net_exposure_weight": max(0.0, float(cfg.net_exposure_weight)),
        "gross_exposure_weight": max(0.0, float(cfg.gross_exposure_weight)),
        "concentration_weight": max(0.0, float(cfg.concentration_weight)),
        "turnover_weight": max(0.0, float(cfg.turnover_weight)),
        "score_l2_weight": max(0.0, float(cfg.score_l2_weight)),
        "factor_temperature": max(0.05, float(cfg.factor_temperature)),
    }
    if contract["block_stability_weight"] > 0.0:
        contract["block_count"] = max(2, int(cfg.block_count))
        contract["worst_fraction"] = min(max(float(cfg.worst_fraction), 0.0), 1.0)
    if contract["consistency_weight"] > 0.0:
        contract["augmentation"] = {
            "feature_dropout": min(
                max(float(cfg.augmentation_feature_dropout), 0.0), 0.95
            ),
            "stock_dropout": min(max(float(cfg.augmentation_stock_dropout), 0.0), 0.95),
            "time_dropout": min(max(float(cfg.augmentation_time_dropout), 0.0), 0.95),
            "noise_std": max(0.0, float(cfg.augmentation_noise_std)),
        }
    return contract


def _active_autoencoder_loss_checkpoint_contract(
    config: ExperimentConfig,
) -> dict[str, float]:
    cfg = config.training.portfolio_autoencoder_loss
    return {
        "lambda_turnover": max(0.0, float(cfg.lambda_turnover)),
        "lambda_concentration": max(0.0, float(cfg.lambda_concentration)),
        "lambda_latent": max(0.0, float(cfg.lambda_latent)),
    }


def _training_checkpoint_contract(config: ExperimentConfig) -> dict[str, Any]:
    """Return the explicit schema-4 controls that can change a resumed trajectory.

    Machine-local execution, compilation, ordinary cache placement, DDP, eval
    chunking, VRAM, plotting, explainability, table, and post-processing settings
    deliberately remain in ``configuration`` only.  A cache option that changes
    immutable tensor storage precision is a semantic exception recorded below.
    Active model architecture is fingerprinted independently by the model contract.
    """
    training = config.training
    objective = _normalize_risk_objective(training.loss_type)

    # Tree estimators fit one fully materialized dataset and own their fit
    # hyperparameters in the active model contract. They never construct the
    # neural optimizer, scheduler, mini-batches, AMP/scaler, finite-step checks,
    # or fold warm-start state below. The normalized objective still determines
    # the persisted validation loss and objective-labelled evaluation artifacts.
    if _is_tree_model_name(training.model_name):
        return {
            "objective": objective,
            **({"validation_and_stopping": {
                "early_stopping_no_improve_ratio": float(training.early_stopping_no_improve_ratio),
                "early_stopping_reference_epochs": int(training.early_stopping_reference_epochs),
            }} if training.early_stopping_reference_epochs else {}),
        }

    compaction_mode = _normalize_train_symbol_compaction(
        training.train_symbol_compaction
    )
    batching_contract: dict[str, Any] = {
        "batch_size_train": int(training.batch_size_train),
        "min_batch_size": int(training.min_batch_size),
        "auto_batch_size": bool(training.auto_batch_size),
        "train_symbol_compaction": compaction_mode,
    }
    if not training.ddp_broadcast_buffers:
        batching_contract["ddp_broadcast_buffers"] = False
    if training.ddp_trajectory_gradient_sync == "trajectory":
        batching_contract["gradient_sync"] = "once_per_trajectory_dense_mean_v1"
    if training.day_trade_annual_episode_sharding:
        from stockagent.training.episode_parallel import EPISODE_PARALLEL_ABI
        batching_contract["annual_episode_sharding"] = {
            "abi": EPISODE_PARALLEL_ABI,
            "world_size": int(training.day_trade_annual_episode_world_size),
            "ownership": "whole_configured_accounts_greedy_valid_rows_chronological_v1",
            "local_financial_block_rows": "global_batch_size_divided_by_world_size",
            "bptt": "detach_at_local_block_and_annual_account_boundaries",
            "gradient_weighting": "global_valid_date_weighted_mean",
        }
    if compaction_mode != "none":
        batching_contract["train_symbol_compaction_bucket_size"] = (
            _normalize_train_symbol_compaction_bucket_size(
                training.train_symbol_compaction_bucket_size
            )
        )
    fold_continuation_contract: dict[str, Any] = {
        "warm_start_from_previous_fold": bool(
            training.warm_start_from_previous_fold
        ),
        "pretrained_initialization_root": (
            None
            if training.pretrained_initialization_root is None
            else str(training.pretrained_initialization_root)
        ),
        "pretrained_initialization_fold_policy": str(
            training.pretrained_initialization_fold_policy
        ),
        "pretrained_initialization_feature_adapter": str(
            training.pretrained_initialization_feature_adapter
        ),
        "pretrained_initialization_symbol_adapter": str(
            training.pretrained_initialization_symbol_adapter
        ),
        "pretrained_initialization_require_exact_backbone": bool(
            training.pretrained_initialization_require_exact_backbone
        ),
        "pretrained_initialization_validation_guard": bool(
            training.pretrained_initialization_validation_guard
        ),
        "pretrained_initialization_trainable_parameter_prefixes": [
            str(value)
            for value in training.pretrained_initialization_trainable_parameter_prefixes
        ],
    }
    if training.pretrained_initialization_require_improvement_over_flat_cash:
        # False is the historical behavior. Omit the inactive default so adding
        # this opt-in guard does not invalidate unrelated checkpoints created
        # before the configuration field existed.
        fold_continuation_contract[
            "pretrained_initialization_require_improvement_over_flat_cash"
        ] = True
    if training.day_trade_sub_lot_recovery:
        fold_continuation_contract["day_trade_sub_lot_recovery"] = "one_lot_fifo_utility_v1"
    if training.day_trade_dense_allocation_backward:
        fold_continuation_contract["day_trade_dense_allocation_backward"] = "dense_log_shape_softmax_adjoint_sparse_exact_forward_v2"
    if training.day_trade_training_annual_episodes:
        fold_continuation_contract["day_trade_training_annual_episodes"] = (
            day_trade_training_episode_contract(config)
        )
    from stockagent.training.return_adjoint import RETURN_ADJOINT_OBJECTIVES, return_adjoint_contract
    if objective in RETURN_ADJOINT_OBJECTIVES:
        fold_continuation_contract["return_adjoint"] = return_adjoint_contract(
            objective, dated_futures=config.trading.tw_futures_account_calendar_contract is not None,
            record_log_gradient=training.futures_mgda_record_log_gradient,
            mgda_refresh_interval=training.futures_mgda_refresh_interval,
            recorded_market_packet=training.futures_replay_recorded_market_packet,
        )
    contract: dict[str, Any] = {
        "seed": int(training.seed),
        "objective": objective,
        "optimizer": {
            **optimizer_checkpoint_fields(training),
            **sharpness_checkpoint_fields(training),
            "learning_rate": float(training.learning_rate),
            "weight_decay": float(training.weight_decay),
            "grad_clip_norm": float(training.grad_clip_norm),
            **(
                {"step_cadence": "full_chronological_trajectory"}
                if (
                    training.futures_portfolio_optimizer_step_per_trajectory
                    or training.day_trade_optimizer_step_per_trajectory
                    or training.crypto_optimizer_step_per_trajectory
                )
                else {}
            ),
        },
        "scheduler": _active_scheduler_checkpoint_contract(config),
        "batching": batching_contract,
        "fold_continuation": fold_continuation_contract,
        "validation_and_stopping": {
            "early_stopping_no_improve_ratio": float(
                training.early_stopping_no_improve_ratio
            ),
            **({"early_stopping_reference_epochs": int(training.early_stopping_reference_epochs)}
               if training.early_stopping_reference_epochs else {}),
            "early_stopping_min_delta": float(training.early_stopping_min_delta),
            "best_checkpoint_max_epoch": int(training.best_checkpoint_max_epoch),
            "val_interval_epochs": int(training.val_interval_epochs),
        },
        "finite_checks": {
            "finite_check_interval_steps": max(
                0,
                int(training.finite_check_interval_steps),
            ),
        },
        "precision": {
            "amp_dtype": str(config.environment.amp_dtype),
            "use_tensor_cores": bool(config.environment.use_tensor_cores),
        },
    }
    if trajectory_device_finite_guard_enabled():
        contract["finite_checks"]["trajectory_device_guard"] = TRAJECTORY_DEVICE_FINITE_GUARD_ABI
    execution_mode = normalize_execution_mode(config.trading.execution_mode)
    covariance_lag_batch_size = min(
        int(training.lookback),
        int(getattr(training, "temporal_basis_covariance_lag_batch_size", 1)),
    )
    if covariance_lag_batch_size > 1:
        # Batched reductions preserve the estimator and FP64 accumulation but
        # may select a different floating-point reduction schedule. Do not
        # silently resume a trajectory under that opted-in PCA schedule.
        model_contract = _active_model_config(config)
        families = model_contract.get("values", {}).get("temporal_basis_families", [])
        if any(str(name).lower().replace("-", "_") in {"pca", "klt", "pca_klt", "pca/klt"} for name in families):
            contract["temporal_basis_covariance_schedule"] = {
                "version": 1, "lag_batch_size": covariance_lag_batch_size,
                "product_dtype": "source_fp32_or_fp64", "reduction_dtype": "float64",
            }
    if training.futures_training_max_drawdown is not None:
        contract["exact_policy_step"] = {
            "version": (5 if (training.futures_training_risk_tangent
                              and not training.futures_training_stop_on_rejected_step)
                        else 4 if training.futures_training_max_drawdown == "benchmark"
                        else 3 if training.futures_training_risk_interior
                        else 2 if training.futures_training_risk_tangent else 1),
            "training_max_drawdown": ("benchmark" if training.futures_training_max_drawdown == "benchmark"
                                      else float(training.futures_training_max_drawdown)),
            "max_backtracks": 8,
            "acceptance": "full_training_exact_log_utility_nonincrease_and_solvency",
        }
        if training.futures_training_risk_tangent:
            contract["exact_policy_step"]["direction"] = "adam_then_training_drawdown_tangent"
        if training.futures_training_risk_interior:
            contract["exact_policy_step"]["direction"] += "_with_normal_reflection_candidate"
        if (training.futures_training_risk_tangent
                and not training.futures_training_stop_on_rejected_step):
            # Preserve historical fingerprints unless the effective stopping
            # policy changes. Account replay and candidate acceptance do not.
            contract["exact_policy_step"]["stop_on_rejected_step"] = False
    if (execution_mode == "tw_stock_context_futures_portfolio"
            and config.trading.tw_futures_portfolio_capital_basis == "initial_margin"):
        from stockagent.data.tw_futures_margin import MARGIN_TRAINING_GRADIENT_CONTRACT_VERSION
        # Inference still uses the same exact account; old Adam state must not
        # resume with corrected opening funding / expiry / permission tangents.
        contract["futures_margin_backward_contract_version"] = (
            MARGIN_TRAINING_GRADIENT_CONTRACT_VERSION
        )
        if training.futures_recurrent_fusion:
            contract["futures_margin_recurrent_fusion"] = "daily_basket_and_position_axes_inductor_v1"
        if training.futures_policy_implicit_entmax_backward:
            contract["futures_policy_selector_backward"] = "exact_forward_selector_implicit_entmax15_v1"
    if execution_mode == "crypto_perpetual":
        # Forward account values are unchanged; the exact signed-cap derivative
        # at a zero rebalance is not the historical sign/abs derivative. Keep
        # inference replay possible but never reuse the old Adam trajectory.
        contract["crypto_backward_contract_version"] = (
            CRYPTO_PERPETUAL_BACKWARD_CONTRACT_VERSION
        )
    if execution_mode == "tw_index_futures_day":
        contract["integer_gradient_contract_version"] = int(
            TW_INDEX_FUTURES_TRAINING_GRADIENT_CONTRACT_VERSION
        )
    if execution_mode == "tw_day_trade":
        from stockagent.backtest.tw_day_trade_inventory import INVENTORY_VOLUME_ADJOINT_ABI
        contract["physical_fifo_volume_adjoint_contract"] = INVENTORY_VOLUME_ADJOINT_ABI
        from stockagent.backtest.tw_inventory_scan import inventory_prefix_contract
        prefix = inventory_prefix_contract()
        if prefix is not None:
            contract["physical_fifo_prefix_contract"] = prefix
        from stockagent.backtest.tw_day_trade_graph_transport import packed_session_copy_contract
        transport = packed_session_copy_contract()
        if transport is not None:
            contract["physical_fifo_packed_copy_contract"] = transport
    if (execution_mode == "tw_day_trade" and
        str(os.environ.get("STOCKAGENT_DAY_TRADE_EXPLICIT_GRAPH", "0")).lower()
            not in {"0", "false", "off", "no"}):
        from stockagent.backtest.tw_day_trade_graph import explicit_carry_graph_contract
        contract["physical_fifo_explicit_graph_contract"] = explicit_carry_graph_contract()
    if (
        execution_mode in TW_CARRYING_EXECUTION_MODES
        or execution_mode == "tw_day_trade"
    ):
        contract["settlement_gradient_horizon_rows"] = max(
            0,
            int(getattr(training, "tw_continuous_gradient_horizon_rows", 32)),
        )
    if bool(getattr(training, "cache_train_features_in_amp_dtype", False)):
        # This opt-in changes the immutable feature storage seen by the train
        # executor. Keep default=false schema-4 checkpoints backward compatible,
        # but never resume an opted-in trajectory under a different precision path.
        contract["precision"]["cache_train_features_in_amp_dtype"] = True
    if getattr(config.data, "factorized_feature_manifest", "") and training.enable_torch_compile:
        # Unlike ordinary whole-model compile tuning, this graph cut changes
        # the schedule of bounded checkpointed stock partitions. Make its
        # version a strict resume/artifact control, not configuration-only
        # metadata: older inner-DDP-split optimizer trajectories must not be
        # continued under the new compiled graph ownership.
        contract["factorized_input_graph_contract"] = _factorized_input_graph_contract(config)
    if (training.model_name == "financial_transformer"
            and getattr(config.data, "factorized_feature_manifest", "")
            and training.financial_transformer.factorized_sparse_projection):
        from stockagent.models.factorized_sparse_projection import sparse_adjoint_contract
        if (adjoint := sparse_adjoint_contract()) is not None:
            # The optimizer contract is a separate schema from the model
            # fingerprint. Both must reject a changed FP32 accumulation schedule.
            contract["factorized_sparse_adjoint_contract"] = adjoint
    # These rank objectives return before portfolio post-processing/backtest in
    # risk_aware_loss, so changing the loss activation cannot change gradients.
    if objective not in {"pure_rank", "rank_ic"}:
        contract["loss_portfolio_activation"] = normalize_portfolio_activation(
            _training_loss_portfolio_activation(config)
        )
        loss_min_trade_weight = _training_loss_min_trade_weight(config)
        if loss_min_trade_weight != float(config.trading.min_trade_weight):
            contract["loss_min_trade_weight"] = loss_min_trade_weight
    multitask = _active_multitask_checkpoint_contract(config, objective)
    if multitask:
        contract["multitask_loss"] = multitask
    if objective == "factor_generalization":
        contract["factor_generalization_loss"] = (
            _active_factor_loss_checkpoint_contract(config)
        )
    elif objective == "portfolio_autoencoder":
        contract["portfolio_autoencoder_loss"] = (
            _active_autoencoder_loss_checkpoint_contract(config)
        )
    return contract


def _training_checkpoint_contract_schema_3(
    config: ExperimentConfig,
    *,
    legacy_lr_scheduler_interval: str = "epoch",
) -> dict[str, Any]:
    """Exact training contract written by schema 3 before semantic layering."""
    contract = asdict(config.training)
    # This control was introduced after schema 3.
    contract.pop("early_stopping_reference_epochs", None)
    for config_name in (
        "transformer_base_portfolio",
        "financial_transformer",
    ):
        model_values = contract.get(config_name)
        if isinstance(model_values, Mapping):
            contract[config_name] = _project_temporal_basis_model_config(model_values)
    # Schema 3 predates the executable-policy family entirely.
    contract.pop("executable_portfolio_transformer", None)
    transformer_values = contract.get("transformer_base_portfolio")
    if isinstance(transformer_values, Mapping):
        projected_transformer_values = dict(transformer_values)
        projected_transformer_values.pop("use_latent_factors", None)
        projected_transformer_values.pop("use_market_tokens", None)
        if _active_model_config(config)["config_name"] == "transformer_base_portfolio":
            projected_transformer_values = _legacy_transformer_base_switch_projection(
                transformer_values
            )
        contract["transformer_base_portfolio"] = projected_transformer_values
    # This storage-precision option was introduced by schema 4.  It must not be
    # synthesized into a historical schema-3 fingerprint; the compatibility
    # constraint below separately prevents unsafe optimizer resume when enabled.
    contract.pop("cache_train_features_in_amp_dtype", None)
    contract.pop("compile_eval_model", None)
    contract.pop("factorized_encoder_checkpoint", None)
    contract.pop("day_trade_optimizer_step_per_trajectory", None)
    contract.pop("day_trade_sub_lot_recovery", None)
    contract.pop("day_trade_training_annual_episodes", None)
    contract.pop("day_trade_annual_episode_sharding", None)
    contract.pop("day_trade_annual_episode_world_size", None)
    contract.pop("crypto_optimizer_step_per_trajectory", None)
    contract.pop("futures_training_max_drawdown", None)
    contract.pop("futures_training_risk_tangent", None)
    contract.pop("futures_training_risk_interior", None)
    contract.pop("futures_training_stop_on_rejected_step", None)
    # This decoupling control did not exist in schema 3; historical runs always
    # used trading.min_trade_weight in the loss.
    contract.pop("loss_min_trade_weight", None)
    # Schema 3 recorded this field even though no executor ever consumed it.
    # Reconstruct the only honest/effective historical value after removing the
    # no-op from TrainingConfig so old fingerprints remain verifiable.
    contract["train_symbol_subsample_ratio"] = 1.0
    contract["lr_scheduler_interval"] = str(legacy_lr_scheduler_interval)
    contract["precision"] = {
        "amp_dtype": str(config.environment.amp_dtype),
        "use_tensor_cores": bool(config.environment.use_tensor_cores),
    }
    return contract


def _training_checkpoint_contract_schema_2(
    config: ExperimentConfig,
    *,
    legacy_lr_scheduler_interval: str = "epoch",
) -> dict[str, Any]:
    """Compatibility contract emitted by the first layered-manifest release."""
    training = config.training
    model_values = _active_model_config(config)["values"]
    return {
        "seed": int(training.seed),
        "loss_type": str(training.loss_type),
        "loss_portfolio_activation": str(training.loss_portfolio_activation),
        "optimizer": {
            **optimizer_checkpoint_fields(training),
            **sharpness_checkpoint_fields(training),
            "learning_rate": float(training.learning_rate),
            "weight_decay": float(training.weight_decay),
            "grad_clip_norm": float(training.grad_clip_norm),
        },
        "scheduler": {
            "enabled": bool(training.enable_lr_scheduler),
            "name": str(training.lr_scheduler),
            "interval": str(legacy_lr_scheduler_interval),
            "t_max": int(training.lr_scheduler_t_max),
            "eta_min": float(training.lr_scheduler_eta_min),
            "warmup_steps": int(training.lr_scheduler_warmup_steps),
            "step_size": int(training.lr_scheduler_step_size),
            "gamma": float(training.lr_scheduler_gamma),
            "patience": int(training.lr_scheduler_patience),
            "threshold": float(training.lr_scheduler_threshold),
        },
        "batching": {
            "batch_size_train": int(training.batch_size_train),
            "train_symbol_subsample_ratio": 1.0,
            "train_symbol_compaction": str(training.train_symbol_compaction),
            "train_symbol_compaction_bucket_size": int(
                training.train_symbol_compaction_bucket_size
            ),
        },
        "precision": {
            "amp_dtype": str(config.environment.amp_dtype),
            "use_tensor_cores": bool(config.environment.use_tensor_cores),
        },
        "model_training_outputs": {
            name: model_values[name]
            for name in ("return_aux", "return_aux_details")
            if name in model_values
        },
        "multitask_loss": asdict(training.multitask_loss),
        "factor_generalization_loss": asdict(training.factor_generalization_loss),
        "portfolio_autoencoder_loss": asdict(training.portfolio_autoencoder_loss),
    }


_PRE_EXECUTION_MODE_TRADING_FIELDS = (
    "frequency",
    "buy_fee_rate",
    "sell_fee_rate",
    "long_only",
    "max_turnover_ratio",
    "max_volume_participation",
    "volume_participation_equity",
    "reporting_leverage",
    "min_trade_weight",
    "portfolio_activation",
)


def _trading_checkpoint_contract_schema_3(
    config: ExperimentConfig,
) -> dict[str, Any]:
    """Reproduce the trading payload written before execution modes existed."""

    return {
        name: getattr(config.trading, name)
        for name in _PRE_EXECUTION_MODE_TRADING_FIELDS
    }


def _trading_checkpoint_contract_schema_2(config: ExperimentConfig) -> dict[str, Any]:
    """Map the reporting-only leverage name back to the schema-2 spelling."""
    contract = _trading_checkpoint_contract_schema_3(config)
    contract["leverage"] = contract.pop("reporting_leverage")
    return contract


def _evaluation_checkpoint_contract(config: ExperimentConfig) -> dict[str, Any]:
    contract = asdict(config.evaluation)
    # Preserve exact compatibility for inactive opt-in research controls.
    for name in ("log_utility_risk_aversion", "log_utility_downside_aversion",
                 "log_utility_benchmark_shortfall_aversion"):
        if contract[name] == 0:
            contract.pop(name)
    return contract


def _legacy_checkpoint_setting_contract(
    config: ExperimentConfig,
    active_model: Mapping[str, Any],
    *,
    legacy_lr_scheduler_interval: str = "epoch",
) -> dict[str, Any]:
    legacy_model_values = dict(active_model["values"])
    if str(active_model.get("config_name", "")) == "transformer_base_portfolio":
        legacy_model_values = _legacy_transformer_base_switch_projection(
            legacy_model_values
        )
    return {
        "model_name": str(config.training.model_name),
        "model": legacy_model_values,
        "loss_type": str(config.training.loss_type),
        "loss_portfolio_activation": str(config.training.loss_portfolio_activation),
        "trading": _trading_checkpoint_contract_schema_2(config),
        "evaluation": _evaluation_checkpoint_contract(config),
        "multitask_loss": asdict(config.training.multitask_loss),
        "optimizer": {
            "learning_rate": float(config.training.learning_rate),
            "weight_decay": float(config.training.weight_decay),
            "lr_scheduler": str(config.training.lr_scheduler),
            "lr_scheduler_interval": str(legacy_lr_scheduler_interval),
            "lr_scheduler_warmup_steps": int(config.training.lr_scheduler_warmup_steps),
        },
        "train_symbol_compaction": str(config.training.train_symbol_compaction),
    }


def _trading_checkpoint_contract(config: ExperimentConfig) -> dict[str, Any]:
    """Return trading controls consumed by canonical loss/backtest execution."""
    trading = config.trading
    execution_mode = str(trading.execution_mode)
    contract: dict[str, Any] = {
        "canonical_backtest_contract_version": int(CANONICAL_BACKTEST_CONTRACT_VERSION),
        "execution_mode": execution_mode,
        "buy_fee_rate": float(trading.buy_fee_rate),
        "sell_fee_rate": float(trading.sell_fee_rate),
        "long_only": bool(trading.long_only),
        "max_turnover_ratio": float(trading.max_turnover_ratio),
        "max_volume_participation": float(trading.max_volume_participation),
        "volume_participation_equity": float(trading.volume_participation_equity),
        "min_trade_weight": float(trading.min_trade_weight),
        "portfolio_activation": normalize_portfolio_activation(
            trading.portfolio_activation
        ),
    }
    if trading.tw_overnight_fixed_close_to_open:
        from stockagent.data.tw_overnight import normalize_overnight_decision_time
        decision_time, _ = normalize_overnight_decision_time(
            config.data.overnight_decision_time
        )
        contract["overnight_fixed_close_to_open"] = {
            "version": 1, "decision": f"{decision_time} Asia/Taipei",
            "entry": "same_session_closing_auction",
            "exit": "next_observed_session_opening_auction",
            "failed_open_exit": "absorbing_execution_failure",
            "source_root": config.data.overnight_1325_root,
            "sizing": "decision_price_fixed_board_lots_exact_integer_audit",
            "training_surrogate": "close_auction_target_weight_continuous_ledger",
            "settlement": "t_plus_2_session_open_carrying_account",
        }
        if config.data.overnight_1325_missing_price_policy == "same_session_close":
            missing_key = f"missing_{decision_time.replace(':', '')}_input"
            contract["overnight_fixed_close_to_open"].update(
                version=2 if decision_time == "13:25" else 3,
                **{missing_key: "same_session_close"},
                timing_assumption="user_authorized_same_close_lookahead_approximation",
            )
    if execution_mode == "crypto_perpetual":
        contract["crypto_perpetual"] = {
            "backtest_contract_version": CRYPTO_PERPETUAL_BACKTEST_CONTRACT_VERSION,
            "execution_minute_utc": int(trading.crypto_execution_minute_utc),
            "stateful_proximal_allocator": bool(trading.crypto_stateful_proximal_allocator),
            "proximal_cost_multiplier": float(trading.crypto_proximal_cost_multiplier),
        }
        if trading.crypto_announced_exit_unlimited_volume:
            # This is an authorized strategy fill approximation, not the
            # exchange's later index-price settlement. Omit the disabled branch
            # entirely so v7 and older constrained-exit replay stay unchanged.
            contract["crypto_perpetual"].update(
                backtest_contract_version=CRYPTO_PERPETUAL_ANNOUNCED_EXIT_BACKTEST_CONTRACT_VERSION,
                announced_exit_unlimited_volume=True,
                announced_exit_policy="dated_zero_target_volume_exempt_side_and_turnover_constrained",
                announced_exit_price="existing_source_backed_execution_price",
                announced_exit_fees="ordinary_executed_buy_sell_fees",
                announced_exit_assumption="user_authorized_research_fill_not_exchange_settlement",
            )
    if execution_mode in {"tw_index_futures_day", "tw_index_derivatives_day"}:
        contract["taiwan_index_futures_day"] = {
            "backtest_contract_version": int(
                TW_INDEX_FUTURES_DAY_BACKTEST_CONTRACT_VERSION
            ),
            "data_path": str(trading.tw_index_futures_data_path),
            "all_products_context_path": str(
                trading.tw_index_futures_all_products_context_path
            ),
            "reference_product": str(trading.tw_index_futures_reference_product),
            "initial_capital": float(trading.tw_index_futures_initial_capital),
            "max_abs_exposure": float(trading.tw_index_futures_max_abs_exposure),
            "exchange_and_clearing_fee_per_side_twd": list(
                trading.tw_index_futures_exchange_and_clearing_fee_per_side_twd
            ),
            "total_fee_per_side_twd": list(
                trading.tw_index_futures_total_fee_per_side_twd
            ),
            "transaction_tax_rate_per_trade": float(
                trading.tw_index_futures_sell_transaction_tax_rate
            ),
            "slippage_points_per_side": list(
                trading.tw_index_futures_slippage_points_per_side
            ),
            "basket_fee_penalty": float(trading.tw_index_futures_basket_fee_penalty),
        }
        afterhours_context_path = (
            trading.tw_index_futures_all_products_afterhours_context_path
        )
        if afterhours_context_path is not None:
            contract["taiwan_index_futures_day"][
                "all_products_afterhours_context_path"
            ] = str(afterhours_context_path)
    if execution_mode == "tw_futures_portfolio_day":
        from stockagent.data.tw_futures_portfolio_daily import (
            TAIFEX_FUTURES_PORTFOLIO_BACKTEST_CONTRACT_VERSION,
            TAIFEX_FUTURES_PORTFOLIO_DATA_CONTRACT_VERSION,
            TAIFEX_FUTURES_PORTFOLIO_FIXED_SLOT_COUNT,
            TAIFEX_FUTURES_PORTFOLIO_MAX_SAFE_LOOKBACK,
            TAIFEX_FUTURES_PORTFOLIO_SLOT_REUSE_COOLDOWN_SESSIONS,
        )

        contract["taiwan_futures_portfolio_day"] = {
            "data_contract_version": int(
                TAIFEX_FUTURES_PORTFOLIO_DATA_CONTRACT_VERSION
            ),
            "backtest_contract_version": int(
                TAIFEX_FUTURES_PORTFOLIO_BACKTEST_CONTRACT_VERSION
            ),
            "data_path": str(trading.tw_futures_portfolio_data_path),
            "symbol_contract": (
                "fixed_global_slot_with_lifetime_stable_physical_contract"
            ),
            "fixed_model_output_slots": int(
                TAIFEX_FUTURES_PORTFOLIO_FIXED_SLOT_COUNT
            ),
            "slot_reuse_cooldown_sessions": int(
                TAIFEX_FUTURES_PORTFOLIO_SLOT_REUSE_COOLDOWN_SESSIONS
            ),
            "maximum_safe_lookback_sessions": int(
                TAIFEX_FUTURES_PORTFOLIO_MAX_SAFE_LOOKBACK
            ),
            "tenor_sort_key": (
                "weekly_numbered_wednesday_monthly_third_wednesday_ordering_"
                "proxy_not_legal_last_trade_date"
            ),
            "roll_gap_treatment": "mandatory_old_contract_own_close_no_gap_return",
            "accounting": "continuous_notional_research_surrogate",
        }
    if execution_mode == "tw_stock_context_futures_portfolio":
        if trading.tw_futures_portfolio_decision_time is not None:
            from downloader.artifact_io import sha256_file
            from stockagent.data.tw_futures_decision_clock import read_clock_manifest
            clock_path = Path(trading.tw_futures_portfolio_entry_clock_path)
            source_scope_sha = trading.tw_futures_existing_source_clock_sha256
            clock_manifest, clock, manifest_sha = read_clock_manifest(
                clock_path, trading.tw_futures_portfolio_decision_time, existing_source_sha256=source_scope_sha,
            )
            entries_sha256 = sha256_file(clock_path)
            if clock_manifest.get("entries_sha256") != entries_sha256:
                raise ValueError("futures checkpoint clock source differs from its manifest")
            contract["futures_entry_clock"] = {
                **clock,
                "source_path": str(clock_path),
                "source_sha256": entries_sha256,
                "manifest_sha256": manifest_sha,
            }
            if source_scope_sha is not None:
                contract["futures_entry_clock"]["existing_source_manifest_sha256"] = source_scope_sha
            if trading.tw_futures_portfolio_opening_reference_path is not None:
                from stockagent.data.tw_futures_decision_clock import opening_reference_contract_from_manifest
                reference_path = Path(trading.tw_futures_portfolio_opening_reference_path)
                reference_manifest_path = reference_path.with_name("opening_reference_manifest.json")
                reference_manifest = json.loads(reference_manifest_path.read_text(encoding="utf-8"))
                reference_contract = opening_reference_contract_from_manifest(
                    reference_manifest, trading.tw_futures_portfolio_decision_time)
                reference_sha256 = sha256_file(reference_path)
                pair = clock_manifest.get('pair_identity')
                daily = clock_manifest.get('source_daily_sha256')
                if (not isinstance(pair, str) or not pair or not isinstance(daily, str) or len(daily) != 64
                        or reference_manifest.get('pair_identity') != pair
                        or reference_manifest.get('source_daily_sha256') != daily
                        or clock_manifest.get('opening_reference_sha256', reference_sha256) != reference_sha256
                        or reference_manifest.get('data_sha256') != reference_sha256):
                    raise ValueError('futures checkpoint opening reference differs from its paired source')
                contract["futures_opening_reference"] = {
                    **reference_contract,
                    "model_encoder": "four_relative_reference_channels_linear_residual_v1",
                    "source_path": str(reference_path), "source_sha256": reference_sha256,
                    "manifest_sha256": sha256_file(reference_manifest_path),
                }
        if trading.tw_futures_portfolio_benchmark_mode == "tx_front_rolling_1x_gross":
            contract["futures_benchmark_contract"] = {
                "version": 1,
                "mode": "tx_front_rolling_1x_gross",
                "source_path": str(trading.tw_futures_portfolio_benchmark_data_path or trading.tw_futures_portfolio_data_path),
                "source_sha256": trading.tw_futures_portfolio_benchmark_sha256,
                "product": "TX",
                "clock": "front_contract_own_previous_session_close_to_current_close",
                "roll": "switch_at_preceding_session_close_no_calendar_spread_gap",
                "costs": "gross_no_fees_or_tax",
                "coverage": "verified_source_sessions_only",
            }
        if trading.tw_futures_portfolio_capital_basis == "initial_margin":
            from stockagent.data.tw_futures_margin import MARGIN_ACCOUNTING_CONTRACT_VERSION
            contract["futures_margin_contract"] = {
                "version": MARGIN_ACCOUNTING_CONTRACT_VERSION,
                "capital_basis": "signed_initial_margin_budget",
                "rules_path": trading.tw_futures_portfolio_margin_rules_path,
                "broker_multiplier": trading.tw_futures_portfolio_broker_margin_multiplier,
                "liquidation_ratio": trading.tw_futures_portfolio_margin_liquidation_ratio,
                "marking": (trading.tw_futures_portfolio_valuation_research_contract
                    or "official_settlement_then_next_open_gap"),
                "margin_call_policy": "next_open_flat_no_external_capital",
                "position_limit_policy": "absolute_group_units_reduce_excess_only",
                "surrogate": "grouped_margin_cash_solvency_recovery_v2",
                "risk_clock": "daily_open_and_settlement_only",
            }
            if trading.tw_futures_account_calendar_contract is not None:
                contract["futures_margin_contract"].update(
                    account_calendar_contract=trading.tw_futures_account_calendar_contract,
                    risk_clock="dated_futures_account_events_and_stock_decisions",
                    training_event_credit="preceding_action_at_batch_boundary_v1",
                    evaluation_account="dated_events_with_contiguous_carry_v1",
                )
                holiday_path = getattr(trading, "tw_futures_holiday_account_dates_source", None)
                if holiday_path is not None:
                    from downloader.artifact_io import sha256_file
                    from stockagent.data.tw_futures_holiday_account_dates import (
                        HOLIDAY_ACCOUNT_DATES_ABI, load_holiday_account_dates,
                    )
                    holiday_source = load_holiday_account_dates(Path(holiday_path), workspace=Path.cwd())
                    contract["futures_margin_contract"]["holiday_account_dates"] = {
                        "contract": HOLIDAY_ACCOUNT_DATES_ABI,
                        "source_path": str(holiday_path),
                        "manifest_sha256": holiday_source.fingerprint,
                        "implementation_sha256": sha256_file(Path(__file__).resolve().parents[1]
                            / "data/tw_futures_holiday_account_dates.py"),
                        "scope": "processing_calendar_only_separate_valuation_admission",
                    }
                valuation_path = getattr(trading, "tw_futures_holiday_valuation_source", None)
                if valuation_path is not None:
                    from downloader.artifact_io import sha256_file
                    from stockagent.data.tw_futures_holiday_c11 import HOLIDAY_C11_ABI, load_holiday_c11
                    valuation_source = load_holiday_c11(Path(valuation_path), workspace=Path.cwd())
                    daily_path = Path(trading.tw_futures_portfolio_data_path)
                    daily_sha = sha256_file(daily_path)
                    if (valuation_source.financial_daily_sha256 is not None
                            and daily_sha != valuation_source.financial_daily_sha256):
                        raise ValueError("holiday C11 source belongs to another financial release")
                    contract["futures_margin_contract"]["holiday_valuations"] = {
                        "contract": HOLIDAY_C11_ABI,
                        "source_path": str(valuation_path),
                        "manifest_sha256": valuation_source.fingerprint,
                        "financial_daily_sha256": daily_sha,
                        "implementation_sha256": sha256_file(Path(__file__).resolve().parents[1]
                            / "data/tw_futures_holiday_c11.py"),
                        "scope": "complete_nonterminal_holiday_marks_separate_calendar_and_cash_admission",
                    }
            if trading.tw_futures_portfolio_valuation_research_contract is not None:
                contract["futures_margin_contract"]["valuation_research_contract"] = trading.tw_futures_portfolio_valuation_research_contract
        if (config.training.model_name == "financial_transformer"
                or trading.tw_futures_portfolio_holding_policy == "intraday"):
            contract["futures_holding_policy"] = {
                "policy": trading.tw_futures_portfolio_holding_policy,
                "minute_data_path": trading.tw_futures_portfolio_minute_data_path,
                "intraday_adapter_version": 1,
                "financial_encoder_futures_adapter_version": 1,
            }
        from stockagent.data.tw_futures_portfolio_daily import (
            FUTURES_MODEL_FEATURE_COLUMNS,
            TAIFEX_FUTURES_PORTFOLIO_BACKTEST_CONTRACT_VERSION,
            TAIFEX_FUTURES_PORTFOLIO_DATA_CONTRACT_VERSION,
            TAIFEX_FUTURES_PORTFOLIO_FEATURE_CONTRACT_VERSION,
            TAIFEX_FUTURES_PORTFOLIO_FIXED_SLOT_COUNT,
            TAIFEX_FUTURES_PORTFOLIO_MAX_SAFE_LOOKBACK,
            TAIFEX_FUTURES_PORTFOLIO_SLOT_REUSE_COOLDOWN_SESSIONS,
        )
        from stockagent.data.tw_stock_context_futures_portfolio import (
            TW_STOCK_CONTEXT_FUTURES_CURRENT_OPEN_MODEL_FEATURE_COLUMNS,
            TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS,
            TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_CURRENT_OPEN_CONTRACT_VERSION,
            TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_EXPIRY_SETTLEMENT_CONTRACT_VERSION,
            TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_GUARDED_CURRENT_OPEN_CONTRACT_VERSION,
            TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_LEGACY_CONTRACT_VERSION,
            TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_CONTRACT_VERSION,
            TW_STOCK_CONTEXT_FUTURES_PRIOR_MARKET_FEATURE_COLUMNS,
            TW_STOCK_CONTEXT_FUTURES_PRIOR_DENOMINATION_MODEL_FEATURE_COLUMNS,
            TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_PRIOR_DENOMINATION_CONTRACT_VERSION,
            TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_PRIOR_CAPACITY_CONTRACT_VERSION,
        )

        from stockagent.data.tw_futures_portfolio_daily import futures_slot_layout_version
        contract["taiwan_stock_context_futures_portfolio"] = {
            "cross_domain_contract_version": int(
                TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_PRIOR_CAPACITY_CONTRACT_VERSION
                if config.data.tw_futures_require_prior_capacity
                else TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_PRIOR_DENOMINATION_CONTRACT_VERSION
                if config.data.tw_futures_denomination_context_basis == "prior_settlement"
                else TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_EXPIRY_SETTLEMENT_CONTRACT_VERSION
                if config.data.tw_futures_expiry_settlement_valuation
                else TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_GUARDED_CURRENT_OPEN_CONTRACT_VERSION
                if config.data.tw_futures_carry_valuation_max_abs_simple_return > 0.0
                else TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_CURRENT_OPEN_CONTRACT_VERSION
                if config.data.tw_futures_current_open_feature
                else TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_CONTRACT_VERSION
                if trading.tw_futures_portfolio_integer_contracts
                else TW_STOCK_CONTEXT_FUTURES_PORTFOLIO_LEGACY_CONTRACT_VERSION
            ),
            "data_contract_version": futures_slot_layout_version(config.data.tw_futures_portfolio_slot_count),
            "feature_contract_version": int(
                TAIFEX_FUTURES_PORTFOLIO_FEATURE_CONTRACT_VERSION
            ),
            "backtest_contract_version": int(
                TAIFEX_FUTURES_PORTFOLIO_BACKTEST_CONTRACT_VERSION
            ),
            "data_path": str(trading.tw_futures_portfolio_data_path),
            "input_universe": "full_ordered_cash_stock_feature_panel",
            "action_universe": "fixed_all_taifex_futures_slots",
            "fixed_model_output_slots": int(
                config.data.tw_futures_portfolio_slot_count
            ),
            "candidate_feature_columns": list(
                TW_STOCK_CONTEXT_FUTURES_PRIOR_DENOMINATION_MODEL_FEATURE_COLUMNS
                if config.data.tw_futures_denomination_context_basis == "prior_settlement"
                else TW_STOCK_CONTEXT_FUTURES_CURRENT_OPEN_MODEL_FEATURE_COLUMNS
                if config.data.tw_futures_current_open_feature
                else TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS
                if trading.tw_futures_portfolio_integer_contracts
                else TW_STOCK_CONTEXT_FUTURES_PRIOR_MARKET_FEATURE_COLUMNS
            ),
            "candidate_clock": (
                "completed_futures_session_t_minus_1_and_prior_settlement_denomination"
                if config.data.tw_futures_denomination_context_basis == "prior_settlement"
                else "market_features_t_minus_1_plus_session_t_08:45_futures_open"
                if config.data.tw_futures_current_open_feature
                else "market_features_t_minus_1_plus_09:00_known_denomination_metadata"
                if trading.tw_futures_portfolio_integer_contracts
                else "completed_futures_session_t_minus_1_only"
            ),
            "cash_stock_information_clock": (
                "completed_cash_stock_sessions_through_t_minus_1"
                if config.data.tw_futures_current_open_feature
                else "configured_cash_stock_panel_clock"
            ),
            "current_futures_open_feature": bool(
                config.data.tw_futures_current_open_feature
            ),
            "entry_price_clock": (
                "08:45_daily_session_open_same_print_research_proxy"
                if config.data.tw_futures_current_open_feature
                else "configured_daily_futures_execution_proxy"
            ),
            "policy_mask": (
                "prior_slot_context_same_physical_contract_and_positive_prior_volume_capacity"
                if config.data.tw_futures_require_prior_capacity
                else "prior_slot_context_same_physical_contract_valid_current_open_"
                "and_physical_contract_carry_valuation_integrity"
                if config.data.tw_futures_carry_valuation_max_abs_simple_return > 0.0
                else "prior_slot_context_same_physical_contract_and_valid_current_open"
                if config.data.tw_futures_current_open_feature
                else "prior_slot_context_and_same_physical_contract_at_session_t"
            ),
            "execution_mask": (
                "current_open_shared_with_policy_close_and_fill_executor_only"
                if config.data.tw_futures_current_open_feature
                else "current_observed_open_close_quote_executor_only"
            ),
            "slot_reuse_cooldown_sessions": int(
                TAIFEX_FUTURES_PORTFOLIO_SLOT_REUSE_COOLDOWN_SESSIONS
            ),
            "maximum_safe_lookback_sessions": int(
                TAIFEX_FUTURES_PORTFOLIO_MAX_SAFE_LOOKBACK
            ),
            "holding": "same_physical_contract_cross_session_until_own_expiry",
            "expiry_settlement_valuation": bool(
                config.data.tw_futures_expiry_settlement_valuation
            ),
            "expiry_exit_price_source": (
                "receipt_backed_official_taifex_final_settlement"
                if config.data.tw_futures_expiry_settlement_valuation
                else "observed_contract_close"
            ),
            "final_settlement_path": (
                str(config.trading.tw_futures_portfolio_final_settlement_path)
                if config.data.tw_futures_expiry_settlement_valuation
                else None
            ),
            "missing_final_settlement_policy": (
                "quarantine_entire_physical_contract_no_redistribution"
                if config.data.tw_futures_expiry_settlement_valuation
                else None
            ),
            "roll_gap_treatment": "mandatory_old_contract_own_close_no_gap_return",
            "accounting": (
                "signed_integer_contracts_full_absolute_notional_recurrent_equity"
                if trading.tw_futures_portfolio_integer_contracts
                else "continuous_notional_research_surrogate"
            ),
            "integer_contracts": bool(
                trading.tw_futures_portfolio_integer_contracts
            ),
            "integer_initial_capital_twd": float(
                trading.tw_futures_portfolio_integer_initial_capital
            ),
            **({"integer_fee_contract": trading.tw_futures_portfolio_integer_commission_contract,
                "network_order_commission_twd": {group: getattr(trading, f"tw_futures_portfolio_fee_{group}_twd")
                    for group in ("large", "standard", "stock", "micro")},
                "legacy_interest_commission_twd": trading.tw_futures_portfolio_integer_fee_per_contract_per_side_twd,
                "cash_settlement_commission": "same_per_contract_as_order"}
               if trading.tw_futures_portfolio_integer_commission_contract else {
                "integer_fixed_fee_per_contract_per_side_twd": float(
                    trading.tw_futures_portfolio_integer_fee_per_contract_per_side_twd)}),
            "integer_pairing": (
                "same_underlying_same_delivery_standard_plus_mini_joint_basket"
            ),
            "integer_transaction_tax": (
                "date_versioned_statutory_rate_rounded_per_contract_per_side"
            ),
            "integer_capacity": (
                "floor_prior_session_volume_times_max_volume_participation"
            ),
            "integer_training_surrogate": (
                TW_FUTURES_PORTFOLIO_INTEGER_RECOVERABLE_TRAINING_SURROGATE
                if config.training.futures_portfolio_recoverable_backward
                else TW_FUTURES_PORTFOLIO_INTEGER_TRAINING_SURROGATE
                if trading.tw_futures_portfolio_integer_contracts
                else None
            ),
            "integer_recoverable_backward": bool(
                config.training.futures_portfolio_recoverable_backward
            ),
            "integer_training_forward": (
                TW_FUTURES_PORTFOLIO_INTEGER_TRAINING_FORWARD
                if trading.tw_futures_portfolio_integer_contracts
                and not config.training.futures_portfolio_training_surrogate_only
                else "surrogate_only"
                if trading.tw_futures_portfolio_integer_contracts
                else None
            ),
            "denomination_aware_model_output": bool(
                config.training.transformer_base_portfolio
                .futures_denomination_aware_output
            ),
            "denomination_hard_projection_owner": (
                "exact_integer_executor_dynamic_equity"
                if config.training.transformer_base_portfolio
                .futures_denomination_hard_projection is False
                else "model_fixed_reference_capital_then_exact_integer_executor"
            ),
            "denomination_clock": (
                "prior_settlement_dated_multiplier_and_known_fees_executor_open_only"
                if config.data.tw_futures_denomination_context_basis == "prior_settlement"
                else "08:45_same_print_group_tier_and_open_notional_research_proxy"
                if config.data.tw_futures_current_open_feature
                else "09:00_known_group_tier_and_observed_08:45_open_notional"
                if trading.tw_futures_portfolio_integer_contracts
                else None
            ),
            "unfilled_notional": "same_group_cash_no_cross_group_redistribution",
            "carry_valuation_max_abs_simple_return": float(
                config.data.tw_futures_carry_valuation_max_abs_simple_return
            ),
            "carry_valuation_failure": (
                "quarantine_entire_stock_or_etf_physical_contract_no_return_clipping"
                if config.data.tw_futures_carry_valuation_max_abs_simple_return > 0.0
                else "disabled"
            ),
        }
        if trading.tw_futures_portfolio_capital_basis == "initial_margin":
            from stockagent.data.tw_futures_margin import (
                MARGIN_FEATURE_COLUMNS, MARGIN_AMOUNT_FEATURE_COLUMNS,
                MARGIN_ACCOUNTING_CONTRACT_VERSION,
            )
            margin_features = (
                MARGIN_AMOUNT_FEATURE_COLUMNS
                if config.training.financial_transformer.futures_margin_amount_context
                else MARGIN_FEATURE_COLUMNS
            )
            contract["taiwan_stock_context_futures_portfolio"].update({
                "candidate_feature_columns": list(TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS + margin_features),
                "candidate_clock": "prior_completed_prices_and_rules_known_before_0845",
                "accounting": "integer_initial_margin_budget_with_causal_corporate_inventory_v2",
                "accounting_contract_version": MARGIN_ACCOUNTING_CONTRACT_VERSION,
                # Frozen legacy descriptor of the v12 surrogate below. These
                # fields are already included in deployed v7 trading hashes.
                # Only _training_checkpoint_contract tracks the active adjoint,
                # so a gradient-only change invalidates optimizer resume without
                # breaking identical inference or changing any existing v12 hash.
                "training_gradient_contract_version": 12,
                "integer_training_surrogate": "physical_executed_inventory_anchored_backward_terminal_obligation_scope_v12",
                "integer_training_forward": "exact_integer_margin_account_v7_unfilled_risk_carry",
                "unfilled_risk_liquidation_policy": "retain_whole_contracts_mark_pnl_retry_if_margin_requires_no_extra_penalty",
                "corporate_carry_contract": "one_to_one_prior_slot_rational_quantity_signed_cash_once",
                "position_constraint_policy": "intersect_dated_caps_share_close_capacity_preserve_permitted_existing_excess_without_additions",
                "sample_boundary_policy": "official_settlement_mark_keep_open_positions",
                "denomination_clock": "prior_settlement_margin_ratios_model_current_open_executor_only",
                "unfilled_notional": "unused_margin_budget_no_cross_group_redistribution",
            })
            if config.training.financial_transformer.futures_causal_account_policy:
                from stockagent.models.futures_account_policy import (
                    futures_account_policy_version, futures_account_policy_width,
                    FUTURES_ACCOUNT_STATE_COLUMNS, FUTURES_ACCOUNT_OBSERVATION_COLUMNS,
                )
                section = contract["taiwan_stock_context_futures_portfolio"]
                packet_width = futures_account_policy_width(
                    config.training.financial_transformer.futures_net_notional_cap,
                    config.training.financial_transformer.futures_beta_notional_cap,
                    state_control=getattr(config.training.financial_transformer, "decision_rate_mode", "").startswith("state_"),
                    output_mode=config.training.financial_transformer.portfolio_output_mode,
                    market_only=config.training.financial_transformer.futures_market_only_score_mode != "off")
                section["candidate_feature_columns"] += list(FUTURES_ACCOUNT_OBSERVATION_COLUMNS)
                section["causal_account_policy"] = {
                    "version": futures_account_policy_version(packet_width),
                    "packet_width": packet_width,
                    "state_columns": list(FUTURES_ACCOUNT_STATE_COLUMNS),
                    "risk_lookback": config.training.lookback,
                    "decision_clock": "actual_carried_contracts_previous_settled_nav_before_current_gap_pnl",
                    "gradient": "exact_state_forward_recurrent_anchored_shadow_feedback_backward_v1_batch_boundary_detached",
                    "initialization": "ordinary_market_policy_zero_feedback_residual",
                }
                if config.training.financial_transformer.portfolio_output_mode == "projection_l1":
                    section["causal_account_policy"]["output_projection"] = "unscaled_signed_margin_l1_ball_v1"
                if futures_account_policy_version(packet_width) == 6:
                    section["causal_account_policy"].update(
                        state_columns=["carried_margin_per_nav", "locked_margin_per_nav"],
                        initialization="two_stage_learned_control_v1",
                        output_projection="two_stage_box_prox_margin_budget_v1")
                if getattr(config.training.financial_transformer,"futures_one_lot_manifest_path",None):
                    section["causal_account_policy"].update(
                        output_projection="quarter_margin_signed_buy_sell_cash_probabilities_v1",
                        initialization="prequential_native_opportunity_and_trainable_cold_actor",
                        decision_input="native_contract_set_and_prior_only_32_session_participation")
                if config.training.financial_transformer.futures_net_notional_cap is not None:
                    section["causal_account_policy"]["requested_prior_net_notional_cap"] = (
                        config.training.financial_transformer.futures_net_notional_cap)
                    section["causal_account_policy"]["output_projection"] = (
                        "prior_notional_orthogonal_net_cap_then_margin_budget_downscale_v1")
                if config.training.financial_transformer.futures_beta_notional_cap is not None:
                    from stockagent.models.futures_account_policy import FUTURES_BETA_OBSERVATION_COLUMNS
                    section["candidate_feature_columns"] += list(FUTURES_BETA_OBSERVATION_COLUMNS)
                    section["causal_account_policy"].update(
                        requested_prior_beta_notional_cap=config.training.financial_transformer.futures_beta_notional_cap,
                        beta_estimator='prior_simple_settlement_vs_TX_close_OLS_shrunk8_to_one_v1',
                        output_projection='orthogonal_beta_notional_cap_then_learned_margin_budget_downscale_v1')
                if config.training.financial_transformer.futures_residual_signal_context:
                    from stockagent.data.tw_futures_margin import (
                        FUTURES_RESIDUAL_SIGNAL_COLUMNS, FUTURES_RESIDUAL_SIGNAL_CONTRACT,
                    )
                    section["candidate_feature_columns"] += list(FUTURES_RESIDUAL_SIGNAL_COLUMNS)
                    section["residual_signal_context"] = {
                        "contract": FUTURES_RESIDUAL_SIGNAL_CONTRACT,
                        "beta_lookback": config.training.lookback,
                        "clock": "observed_completed_prior_sessions_only",
                        "normalization": "paired_prior_window_rms_float64_reductions",
                        "accounting": "unchanged_exact_fee_net_returns_not_factor_residual_payoffs",
                    }
    if execution_mode in {
        "tw_stock_futures_day_trade",
        "tw_stock_futures_day_trade_0900",
        "tw_stock_futures_day_trade_0900_integer",
        "tw_stock_futures_day_trade_0845_minute",
    }:
        from stockagent.data.tw_stock_futures_day_trade import (
            ENTRY_PRICE_SOURCE_DAILY_SESSION_OPEN_0900_PROXY,
            ENTRY_PRICE_SOURCE_POST_0900_TRADE_SIDECAR,
            TAIFEX_STOCK_FUTURES_DAY_TRADE_BACKTEST_CONTRACT_VERSION,
            TAIFEX_STOCK_FUTURES_DAY_TRADE_0900_BACKTEST_CONTRACT_VERSION,
            TAIFEX_STOCK_FUTURES_DAY_TRADE_DATA_CONTRACT_VERSION,
            TAIFEX_STOCK_FUTURES_0900_ENTRY_DATA_CONTRACT_VERSION,
            TAIFEX_STOCK_FUTURES_INTEGER_BACKTEST_CONTRACT_VERSION,
            TAIFEX_STOCK_FUTURES_INTEGER_DATA_CONTRACT_VERSION,
            STOCK_FUTURES_INTEGER_CANDIDATE_MULTIPLIERS,
            STOCK_FUTURES_INTEGER_EXECUTION_CHANNELS,
        )

        is_minute = execution_mode == "tw_stock_futures_day_trade_0845_minute"
        is_integer = is_minute or execution_mode == "tw_stock_futures_day_trade_0900_integer"
        is_0900 = execution_mode in {
            "tw_stock_futures_day_trade_0900",
            "tw_stock_futures_day_trade_0900_integer",
        }
        entry_source = str(
            trading.tw_stock_futures_day_trade_0900_entry_source
        ).strip().lower()
        contract["taiwan_stock_futures_day_trade"] = {
            "data_contract_version": int(
                TAIFEX_STOCK_FUTURES_DAY_TRADE_DATA_CONTRACT_VERSION
            ),
            "backtest_contract_version": int(
                TAIFEX_STOCK_FUTURES_INTEGER_BACKTEST_CONTRACT_VERSION
                if is_integer
                else TAIFEX_STOCK_FUTURES_DAY_TRADE_0900_BACKTEST_CONTRACT_VERSION
                if is_0900
                else TAIFEX_STOCK_FUTURES_DAY_TRADE_BACKTEST_CONTRACT_VERSION
            ),
            "data_path": str(
                trading.tw_stock_futures_day_trade_data_path
            ),
            "policy_universe": "full_ordered_cash_stock_feature_panel",
            "execution_universe": (
                (
                    "causal_nearby_standard_and_mini_single_stock_futures"
                    if is_integer
                    else "causal_unique_front_month_single_stock_future_only"
                )
            ),
            "selection": (
                "nearest_tenor_per_multiplier_then_prior_volume_prior_open_"
                "interest_product_physical_contract"
                if is_integer
                else "nearest_tenor_then_prior_volume_prior_open_interest_"
                "product_physical_contract"
            ),
            "decision_clock": (
                "observed_cash_open_at_090000_asia_taipei"
                if is_0900
                else "features_complete_through_t_minus_1"
            ),
            "execution_clock": (
                (
                    "taifex_day_session_open_0845_to_close_daily_proxy_for_"
                    "0900_decision"
                    if entry_source
                    == ENTRY_PRICE_SOURCE_DAILY_SESSION_OPEN_0900_PROXY
                    else "first_strictly_later_public_futures_trade_"
                    "through_090059_to_close"
                )
                if is_0900
                else "taifex_day_session_open_to_close"
            ),
            "round_trip_fee_per_contract_per_side_twd": float(
                trading.tw_stock_futures_day_trade_fee_twd
            ),
            "transaction_tax": (
                "date_versioned_stock_price_futures_per_contract_half_up_twd"
            ),
            "initial_capital": float(
                trading.tw_stock_futures_day_trade_initial_capital
            ),
            "capacity": (
                "floor_prior_physical_contract_volume_times_participation"
                if is_integer
                else "prior_selected_contract_volume_notional"
            ),
            "accounting": (
                "exact_forward_integer_contract_fully_collateralized_recurrent_equity"
                if is_integer
                else "continuous_notional_training_surrogate"
            ),
        }
        if is_integer:
            contract["taiwan_stock_futures_day_trade"].update(
                data_contract_version=int(
                    TAIFEX_STOCK_FUTURES_INTEGER_DATA_CONTRACT_VERSION
                ),
                candidate_multipliers=list(
                    STOCK_FUTURES_INTEGER_CANDIDATE_MULTIPLIERS
                ),
                execution_tensor_channels=list(
                    STOCK_FUTURES_INTEGER_EXECUTION_CHANNELS
                ),
                quantity_contract="signed_q_j_int64_whole_contracts_only",
                basket_contract=(
                    "standard_first_residual_mini_compare_one_fewer_standard_"
                    "and_mini_only_no_target_overshoot"
                ),
                collateral_contract=(
                    "long_and_short_reserve_full_absolute_open_notional_plus_"
                    "causal_round_trip_cost_reserve"
                ),
                cash_contract=(
                    "per_underlying_model_cash_sleeve_unfilled_residual_stays_cash_"
                    "no_cross_stock_redistribution"
                ),
                capital_recurrence=(
                    "next_day_equity_equals_prior_equity_plus_actual_gross_pnl_"
                    "minus_fixed_fees_minus_rounded_tax"
                ),
                gradient_contract="exact_forward_straight_through_quantity_v1",
            )
        if is_minute:
            from stockagent.data.tw_stock_futures_minute import (
                MINUTE_CONTRACT_VERSION, TAPE_CHANNELS, HYBRID_CONTRACT_VERSION, HYBRID_TAPE_CHANNELS,
            )
            minute_path = Path(trading.tw_stock_futures_day_trade_minute_data_path)
            minute_manifest = minute_path.parent / "manifest.json"
            daily_cutoff = trading.tw_stock_futures_day_trade_daily_proxy_before
            if trading.tw_stock_futures_day_trade_quarantine_dates:
                contract['taiwan_stock_futures_day_trade']['quarantined_decision_dates'] = list(trading.tw_stock_futures_day_trade_quarantine_dates)
            if trading.tw_stock_futures_day_trade_quarantine_contract_days:
                from stockagent.data.tw_stock_futures_quarantine import CONTRACT_DAY_QUARANTINE_VERSION, CONTRACT_DAY_QUARANTINE_POLICY
                contract['taiwan_stock_futures_day_trade'].update(
                    quarantined_contract_days=list(trading.tw_stock_futures_day_trade_quarantine_contract_days),
                    contract_day_quarantine_version=CONTRACT_DAY_QUARANTINE_VERSION,
                    contract_day_quarantine_policy=CONTRACT_DAY_QUARANTINE_POLICY,
                )
            contract["taiwan_stock_futures_day_trade"].update(
                data_contract_version=MINUTE_CONTRACT_VERSION,
                backtest_contract_version=MINUTE_CONTRACT_VERSION,
                execution_tensor_channels=list(TAPE_CHANNELS),
                decision_clock="0845_prior_completed_stock_features",
                current_session_stock_open_feature=False,
                execution_clock="0846_entry_1320_limit_1324_market_1330_terminal",
                entry_price_source="right_labelled_minute_vwap",
                minute_data_path=str(minute_path),
                minute_manifest_sha256=(hashlib.sha256(minute_manifest.read_bytes()).hexdigest() if minute_manifest.is_file() else None),
                capacity=f"{trading.tw_stock_futures_day_trade_minute_capacity_rounding}_each_completed_minute_matched_contracts_times_participation",
                limit_rule="1320_completed_close_strict_cross_in_1321_to_1324_bars",
                market_rule="1324_replace_then_1325_to_1330_bars",
                terminal_rule="residual_contracts_recorded_absorbing_execution_failure",
                entry_fallback="none_no_daily_open_or_close_substitution",
                gradient_contract=(
                    "exact_integer_forward_adjacent_basket_recoverable_shadow_v3"
                    if config.training.futures_portfolio_recoverable_backward
                    else "exact_integer_forward_executable_minute_quantity_shadow_v2"
                ),
                sample_calendar="all_verified_panel_sessions_including_no_entry_fills",
            )
            if config.training.futures_portfolio_recoverable_backward:
                contract["taiwan_stock_futures_day_trade"].update(
                    gradient_scope="training_only_counterfactual_days_after_exact_execution_failure",
                    gradient_cash_reference="actual_live_equity_else_initial_capital",
                    gradient_constraint="adjacent_integer_basket_residual_notional_L1_coefficient_one",
                    gradient_zero_action="cost_and_residual_aware_one_sided_adjacent_basket_slope",
                    day_trade_margin_discount_eligible=False,
                    collateral_basis="full_notional_research_budget_not_exchange_margin",
                    deadline_basis="user_required_1330_flat_strategy_constraint",
                )
                if config.training.futures_minute_saturation_recovery:
                    contract["taiwan_stock_futures_day_trade"].update(
                        gradient_contract="exact_integer_forward_adjacent_basket_inward_capacity_secant_v6",
                        gradient_capacity_boundary="negative_inward_previous_allocator_basket_secant",
                    )
                if config.training.futures_minute_recovery_objective == "execution_utility":
                    contract["taiwan_stock_futures_day_trade"].update(
                        gradient_contract="exact_integer_forward_feasible_execution_utility_v7",
                        gradient_constraint="exact_log_failure_utility_cash_restoration",
                        gradient_zero_action="cost_aware_improving_first_basket_else_cash",
                        gradient_local_optimum="no_update_if_cash_and_neighbours_do_not_improve",
                        gradient_capacity_boundary="feasible_neighbours_and_cash_restoration",
                    )
            if trading.tw_stock_futures_day_trade_quarantine_dates:
                contract['taiwan_stock_futures_day_trade']['sample_calendar'] = 'verified_panel_sessions_except_explicit_quarantine; stock_feature_calendar_preserved'
            if daily_cutoff is not None:
                contract["taiwan_stock_futures_day_trade"].update(
                    data_contract_version=HYBRID_CONTRACT_VERSION,
                    backtest_contract_version=HYBRID_CONTRACT_VERSION,
                    execution_tensor_channels=list(HYBRID_TAPE_CHANNELS),
                    daily_proxy_before=daily_cutoff,
                    entry_fallback="explicit_pre_cutoff_futures_daily_open_close_only",
                    entry_price_source="pre_cutoff_daily_OPEN_else_right_labelled_minute_VWAP",
                    execution_clock=f"daily_session_open_close_before_{daily_cutoff}_else_0846_1320_1324_1330",
                    capacity="daily_proxy_prior_session_volume_else_each_observed_minute_volume",
                    daily_proxy_caveat="daily_CLOSE_is_not_a_1330_fill; no_minute_fill_or_exit_capacity_proof",
                    terminal_rule="pre_cutoff_daily_CLOSE_assumed_flat_else_residual_absorbing_execution_failure",
                    missing_source_policy="fail_closed_no_post_cutoff_daily_or_zero_return_substitution",
                )
            if trading.tw_stock_futures_day_trade_minute_capacity_rounding != "floor":
                # The hybrid capacity description above is shared by both
                # regimes. Bind rounding explicitly without changing the
                # historical floor checkpoint fingerprint.
                contract["taiwan_stock_futures_day_trade"].update(
                    minute_capacity_rounding=trading.tw_stock_futures_day_trade_minute_capacity_rounding,
                    daily_proxy_capacity_rounding="floor",
                )
        if is_minute and trading.tw_stock_futures_day_trade_residual_policy == "carry":
            from stockagent.data.tw_stock_futures_carry import CARRY_EXTRA_CHANNELS
            final_path = Path(trading.tw_futures_portfolio_final_settlement_path)
            evidence_path = (Path(trading.tw_stock_futures_day_trade_carry_evidence_path)
                             if trading.tw_stock_futures_day_trade_carry_evidence_path else None)
            corporate_path = (Path(trading.tw_stock_futures_day_trade_corporate_action_path)
                              if trading.tw_stock_futures_day_trade_corporate_action_path else None)
            contract["taiwan_stock_futures_day_trade"].update(
                data_contract_version=4, backtest_contract_version=4,
                corporate_action_path=str(corporate_path) if corporate_path else None,
                corporate_action_sha256=(hashlib.sha256(corporate_path.read_bytes()).hexdigest() if corporate_path and corporate_path.is_file() else None),
                corporate_action_receipt_sha256=(hashlib.sha256(corporate_path.with_suffix('.summary.json').read_bytes()).hexdigest() if corporate_path and corporate_path.with_suffix('.summary.json').is_file() else None),
                cash_dividend_rule='previous_signed_contracts_times_floor_per_contract_cash_adjustment_before_open',
                unsupported_corporate_transition='held_position_data_error_before_new_orders_not_new_entry_mask',
                execution_tensor_channels=list(TAPE_CHANNELS) + list(CARRY_EXTRA_CHANNELS),
                residual_policy="carry", terminal_rule="mark_physical_residual_then_next_session_target_difference",
                expiry_rule="official_physical_final_settlement_only",
                daily_valuation_rule="verified_same_day_official_settlement_else_canonical_close_or_last_known",
                daily_valuation_is_official_settlement_guaranteed=False,
                carry_no_trade_evidence_path=(str(evidence_path) if evidence_path else None),
                carry_no_trade_evidence_sha256=(hashlib.sha256(evidence_path.read_bytes()).hexdigest() if evidence_path and evidence_path.is_file() else None),
                carry_no_trade_receipt_sha256=(hashlib.sha256(evidence_path.with_name('official_evidence_manifest.json').read_bytes()).hexdigest() if evidence_path and evidence_path.with_name('official_evidence_manifest.json').is_file() else None),
                final_settlement_path=str(final_path),
                final_settlement_sha256=(hashlib.sha256(final_path.read_bytes()).hexdigest() if final_path.is_file() else None),
                final_settlement_manifest_sha256=(hashlib.sha256(final_path.with_name("manifest.json").read_bytes()).hexdigest() if final_path.with_name("manifest.json").is_file() else None),
                gradient_contract="recurrent_quantity_STE_with_feasible_flat_first_basket_fee_secant_v9",
                gradient_cash_reference="current_marked_equity_detached_for_cash_sizing",
                collateral_basis="full_notional_new_order_budget_old_inventory_encumbered_not_exchange_margin",
                day_trade_margin_discount_eligible=False,
                execution_clock="0846_target_difference_1320_limit_1324_market_1330_residual_carry",
                entry_fallback="none", daily_proxy_before=None,
                missing_source_policy="raise_data_error_before_backward_selection_and_reporting_v9",
                data_failure_return="undefined_nan_diagnostic_only_never_ruin_penalty",
                nonfinite_account_policy="numerical_data_error_not_economic_insolvency",
            )
            if trading.tw_stock_futures_day_trade_corporate_transition_path:
                from stockagent.data.tw_stock_futures_carry import CARRY_TRANSITION_EXTRA_CHANNELS
                from stockagent.data.tw_stock_futures_transition import TRANSITION_POLICY
                transition_path=Path(trading.tw_stock_futures_day_trade_corporate_transition_path)
                contract['taiwan_stock_futures_day_trade'].update(
                    data_contract_version=5,backtest_contract_version=5,
                    execution_tensor_channels=list(TAPE_CHANNELS)+list(CARRY_TRANSITION_EXTRA_CHANNELS),
                    corporate_transition_path=str(transition_path),
                    corporate_transition_manifest_sha256=(hashlib.sha256(transition_path.read_bytes()).hexdigest() if transition_path.is_file() else None),
                    corporate_transition_rule=TRANSITION_POLICY,
                )
            if trading.tw_stock_futures_day_trade_quarantined_carry_policy != 'reject':
                from stockagent.data.tw_stock_futures_carry import CARRY_QUARANTINE_CONTRACT_VERSION, CARRY_QUARANTINE_EXTRA_CHANNELS
                contract['taiwan_stock_futures_day_trade'].update(
                    data_contract_version=CARRY_QUARANTINE_CONTRACT_VERSION,
                    backtest_contract_version=CARRY_QUARANTINE_CONTRACT_VERSION,
                    execution_tensor_channels=list(TAPE_CHANNELS) + list(CARRY_QUARANTINE_EXTRA_CHANNELS),
                    quarantined_carry_policy=trading.tw_stock_futures_day_trade_quarantined_carry_policy,
                    quarantine_valuation='verified_same_day_official_settlement_end_of_day_only',
                    quarantine_execution='no_orders_no_fills_no_fees_preserve_signed_inventory',
                    missing_source_policy='explicit_quarantine_hold_else_raise_data_error_before_backward_selection_and_reporting',
                )
        if is_0900:
            contract["taiwan_stock_futures_day_trade"].update(
                entry_price_source=entry_source,
                current_session_stock_open_feature=True,
                entry_fallback="none_declared_source_is_primary",
                exposure_contract=(
                    "model_projection_to_l1_ball_with_residual_cash_not_forced_full"
                ),
            )
            if entry_source == ENTRY_PRICE_SOURCE_DAILY_SESSION_OPEN_0900_PROXY:
                contract["taiwan_stock_futures_day_trade"].update(
                    entry_data_contract_version=int(
                        TAIFEX_STOCK_FUTURES_DAY_TRADE_DATA_CONTRACT_VERSION
                    ),
                    entry_data_path=str(
                        trading.tw_stock_futures_day_trade_data_path
                    ),
                    execution_causality=(
                        "counterfactual_daily_open_proxy_entry_precedes_"
                        "decision_by_15_minutes_not_live_executable"
                    ),
                )
            elif entry_source == ENTRY_PRICE_SOURCE_POST_0900_TRADE_SIDECAR:
                contract["taiwan_stock_futures_day_trade"].update(
                    entry_data_contract_version=int(
                        TAIFEX_STOCK_FUTURES_0900_ENTRY_DATA_CONTRACT_VERSION
                    ),
                    entry_data_path=str(
                        trading.tw_stock_futures_day_trade_0900_data_path
                    ),
                    execution_causality=(
                        "post_decision_public_trade_price_proxy"
                    ),
                )
    if execution_mode == "tw_index_derivatives_day":
        allow_option_short = bool(
            trading.tw_index_derivatives_day_allow_option_short
        )
        contract["taiwan_index_derivatives_day"] = {
            "backtest_contract_version": int(
                TW_INDEX_DERIVATIVES_DAY_BACKTEST_CONTRACT_VERSION
            ),
            "candidate_contract_version": int(
                TAIFEX_DERIVATIVE_SHORT_CANDIDATE_CONTRACT_VERSION
                if allow_option_short
                else TAIFEX_DERIVATIVE_CANDIDATE_CONTRACT_VERSION
            ),
            "action_count": int(TAIFEX_INDEX_DERIVATIVE_ACTION_COUNT_V4),
            "monthly_options_data_path": str(
                trading.tw_index_options_monthly_data_path
            ),
            "weekly_options_data_path": str(
                trading.tw_index_options_weekly_data_path
            ),
            "maximum_capital_fraction": float(
                trading.tw_index_derivatives_day_maximum_capital_fraction
            ),
            "option_fixed_fee_per_contract_per_side_twd": float(
                trading.tw_index_derivatives_day_option_fixed_fee_per_contract_per_side_twd
            ),
            "option_transaction_tax_rate_per_trade": float(
                trading.tw_index_derivatives_day_option_transaction_tax_rate
            ),
            "option_slippage_points_per_side": float(
                trading.tw_index_derivatives_day_option_slippage_points_per_side
            ),
            "option_price_source": "taifex_daily_first_last_trade_proxy",
            "option_shorting": allow_option_short,
            "option_short_margin_formula": (
                "premium_value_plus_max_a_minus_otm_b"
                if allow_option_short
                else None
            ),
            "option_risk_margin_a_twd": float(
                trading.tw_index_derivatives_day_option_risk_margin_a_twd
            ),
            "option_risk_margin_b_twd": float(
                trading.tw_index_derivatives_day_option_risk_margin_b_twd
            ),
            "option_risk_margin_c_twd": float(
                trading.tw_index_derivatives_day_option_risk_margin_c_twd
            ),
            "option_margin_schedule_as_of": str(
                trading.tw_index_derivatives_day_option_margin_schedule_as_of
            ),
            "option_margin_offsets": str(
                trading.tw_index_derivatives_day_option_margin_offsets
            ),
            "option_margin_underlying_price_source": "official_twse_taiex_opening_index",
            "option_margin_underlying_index_path": str(
                trading.tw_index_derivatives_day_underlying_index_path
            ),
        }
    if execution_mode in TW_STOCK_EXECUTION_MODES:
        contract["taiwan_execution"] = {
            "commission_rate": float(trading.tw_commission_rate),
            "commission_discount": float(trading.tw_commission_discount),
            "commission_rebate_timing": str(trading.tw_commission_rebate_timing),
            "stock_sell_tax": float(trading.tw_stock_sell_tax),
            "etf_sell_tax": float(trading.tw_etf_sell_tax),
            "day_trade_stock_sell_tax": float(trading.tw_day_trade_stock_sell_tax),
            "day_trade_etf_sell_tax": float(trading.tw_day_trade_etf_sell_tax),
            "minimum_commission": float(trading.tw_minimum_commission),
            "commission_rounding": str(trading.tw_commission_rounding),
            "tax_rounding": str(trading.tw_tax_rounding),
            "settlement_lag_sessions": int(trading.tw_settlement_lag_sessions),
            "cash_lot_size": int(trading.tw_cash_lot_size),
            "day_trade_lot_size": int(trading.tw_day_trade_lot_size),
            "short_initial_margin_rate": float(trading.tw_short_initial_margin_rate),
            "short_maintenance_ratio": float(trading.tw_short_maintenance_ratio),
            "short_lot_size": int(trading.tw_short_lot_size),
            "short_handling_fee_rate": float(trading.tw_short_handling_fee_rate),
            "short_capacity_limit_enabled": bool(
                trading.tw_short_capacity_limit_enabled
            ),
            "corporate_action_mode": str(trading.tw_corporate_action_mode),
        }
        if trading.tw_day_trade_subscription_right_policy != "reference_value_cash":
            contract["taiwan_execution"]["subscription_right_policy"] = (
                trading.tw_day_trade_subscription_right_policy
            )
        if trading.tw_day_trade_entry_remainder_policy != "first_minute_only":
            contract["taiwan_execution"]["entry_remainder_policy"] = (
                trading.tw_day_trade_entry_remainder_policy
            )
        if trading.tw_day_trade_short_limit_up_penalty_rate:
            contract["taiwan_execution"]["short_limit_up_close_penalty"] = {
                "contract": "official_limit_up_close_source_residual_short_expense_v1",
                "rate": float(trading.tw_day_trade_short_limit_up_penalty_rate),
                "assessment": "after_source_capacity_before_synthetic_terminal_liquidation",
                "base": "uncovered_short_shares_times_official_close",
            }
        if bool(trading.tw_day_trade_terminal_liquidation_unlimited_capacity):
            contract["taiwan_execution"][
                "day_trade_terminal_liquidation_unlimited_capacity"
            ] = True
            contract["taiwan_execution"]["terminal_liquidation_price"] = (
                "official_close"
            )
        benchmark_sensitive_objectives = {
            "excess_cvar_drawdown",
            "cvar",
            "cvar_drawdown",
            "excess_cvar",
            "outperformance_risk_budget",
            "outperformance_budget",
            "outperformance_first",
        }
        benchmark_affects_optimizer = (
            _normalize_risk_objective(config.training.loss_type)
            in benchmark_sensitive_objectives
            or float(config.training.multitask_loss.volatility_regime_weight) > 0.0
            or float(config.evaluation.log_utility_benchmark_shortfall_aversion) > 0.0
        )
        if execution_mode == "tw_day_trade" and benchmark_affects_optimizer:
            # Reporting-only benchmark repairs are checkpoint-compatible with
            # objectives such as log_utility that never consume the benchmark.
            # Benchmark-sensitive objectives must not resume across alignment
            # semantics because their optimizer trajectories do change.
            contract["taiwan_execution"]["benchmark_alignment"] = (
                "prior_adjusted_close_to_execution_close_v1"
            )
        if (
            execution_mode == "tw_day_trade"
            and config.data.day_trade_minute_execution_root is not None
        ):
            contract["taiwan_execution"]["regular_market_admission"] = (
                regular_market_admission_contract()
            )
        if (
            execution_mode == "tw_day_trade"
            and config.data.day_trade_minute_execution_root is not None
            and config.data.day_trade_minute_execution_policy
            == DAY_TRADE_MINUTE_EXECUTION_POLICY_FULL_VOLUME
        ):
            minute_root = Path(config.data.day_trade_minute_execution_root)
            manifest_path = minute_root / "manifest.json"
            if not manifest_path.is_file():
                raise ValueError(
                    "full-session day-trade checkpoint contract requires "
                    f"minute manifest: {manifest_path}"
                )
            minute_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            minute_dates = minute_manifest.get("dates")
            if not (
                minute_manifest.get("schema_version")
                == DAY_TRADE_MINUTE_SOURCE_SCHEMA_VERSION
                and minute_manifest.get("source") == "shioaji_kbars_1m"
                and minute_manifest.get("research_ready") is True
                and minute_manifest.get("status") == "research_ready"
                and isinstance(minute_dates, list)
                and minute_dates
            ):
                raise ValueError(
                    "full-session day-trade checkpoint contract requires a "
                    "schema-compatible research_ready Shioaji minute manifest"
                )
            contract["taiwan_execution"]["minute_execution"] = {
                "contract_version": int(
                    DAY_TRADE_MINUTE_EXECUTION_CONTRACT_VERSION
                ),
                "policy": str(config.data.day_trade_minute_execution_policy),
                "source_root": str(minute_root),
                "source_manifest_sha256": hashlib.sha256(
                    manifest_path.read_bytes()
                ).hexdigest(),
                "source_schema_version": int(
                    DAY_TRADE_MINUTE_SOURCE_SCHEMA_VERSION
                ),
                "entry_window": "right_labelled_09_01_through_13_19",
                "exit_window": "right_labelled_13_21_through_13_30",
                "source_last_date": str(minute_dates[-1]),
                "continuous_price": "minute_amount_divided_by_volume_shares",
                "closing_auction_price": "official_close",
                "unfilled_entry": "cancel_after_completed_13_20_bar",
                "unfilled_exit": (
                    "research_margin_or_short_conversion_at_official_close"
                ),
                "market_impact": "not_modeled_capacity_upper_bound",
            }
        if str(trading.tw_corporate_action_mode) == "exact":
            contract["taiwan_execution"]["corporate_action_claim_queue_sessions"] = int(
                trading.tw_corporate_action_claim_queue_sessions
            )
    return contract


_SCHEMA_3_MODEL_RUNTIME_FIELDS = {
    "checkpoint_blocks",
    "max_full_tokens",
    "gpu_device_id",
    "n_jobs",
    "return_aux",
    "return_aux_details",
    "sdpa_batch_limit",
    "use_gpu",
    "use_flash_attention",
}

_SCHEMA_4_MODEL_RUNTIME_FIELDS = _SCHEMA_3_MODEL_RUNTIME_FIELDS | {
    "temporal_checkpoint",
}


def _legacy_transformer_base_switch_projection(
    values: Mapping[str, Any],
) -> dict[str, Any]:
    """Project new bottleneck switches onto pre-switch checkpoint semantics.

    Omit the new fields and, only when the switches change the requested preset,
    rewrite it to the effective historical mode. This lets schema 1--3 accept an
    architecture-identical cross-preset spelling. ``latent_only`` remains a new,
    unmatchable mode and therefore cannot resume an old optimizer trajectory.
    """
    projected = dict(values)
    use_latent_factors = projected.pop("use_latent_factors", None)
    use_market_tokens = projected.pop("use_market_tokens", None)
    requested_mode = TransformerBasePortfolioModel._normalize_attention_mode(
        str(projected["attention_mode"])
    )
    effective_mode = TransformerBasePortfolioModel._resolve_attention_mode(
        requested_mode,
        use_latent_factors=use_latent_factors,
        use_market_tokens=use_market_tokens,
    )
    if effective_mode != requested_mode:
        projected["attention_mode"] = effective_mode
    return projected


def _schema_3_checkpoint_model_values(
    active_model: Mapping[str, Any],
) -> dict[str, Any]:
    """Reproduce schema 3's exact generic model-field filtering."""
    values = dict(active_model["values"])
    if str(active_model.get("config_name", "")) == "transformer_base_portfolio":
        values = _legacy_transformer_base_switch_projection(values)
    return {
        name: value
        for name, value in values.items()
        if name not in _SCHEMA_3_MODEL_RUNTIME_FIELDS
    }


def _effective_model_portfolio_mode(
    config: ExperimentConfig,
    config_name: str,
    values: Mapping[str, Any],
) -> str:
    if "portfolio_mode" in values:
        raw_mode = str(values["portfolio_mode"] or "").strip().lower().replace("-", "_")
        if raw_mode in {"", "auto"}:
            raw_mode = "long_only" if config.trading.long_only else "long_short"
        return normalize_portfolio_mode(raw_mode, allow_short_only=config_name in {
            "financial_transformer", "transformer_base_portfolio",
        })
    if config_name == "bottleneck_portfolio_autoencoder":
        is_long_short = bool(values.get("long_short", False)) and not bool(
            config.trading.long_only
        )
        return "long_short" if is_long_short else "long_only"
    return "long_only" if config.trading.long_only else "long_short"


def _transformer_base_checkpoint_model_values(
    config: ExperimentConfig,
    values: Mapping[str, Any],
    feature_names: Sequence[str],
) -> dict[str, Any]:
    """Resolve only architecture/behavior fields active in the selected TBP mode."""
    requested_mode = TransformerBasePortfolioModel._normalize_attention_mode(
        str(values["attention_mode"])
    )
    mode = TransformerBasePortfolioModel._resolve_attention_mode(
        requested_mode,
        use_latent_factors=values.get("use_latent_factors"),
        use_market_tokens=values.get("use_market_tokens"),
    )
    pooling = TransformerBasePortfolioModel._normalize_pooling(
        str(values["temporal_pooling"])
    )
    portfolio_mode = _effective_model_portfolio_mode(
        config,
        "transformer_base_portfolio",
        values,
    )
    output_mode = normalize_portfolio_output_mode(str(values["portfolio_output_mode"]))
    head_layers = max(0, int(values["head_layers"]))
    contract: dict[str, Any] = {
        "d_model": int(values["d_model"]),
        "attention_mode": mode,
        "use_time_pos": bool(values["use_time_pos"]),
        "use_symbol_pos": bool(values["use_symbol_pos"]),
        "input_dropout": float(values["input_dropout"]),
        "norm_type": _normalize_norm_type(str(values["norm_type"])),
        "ffn_type": _normalize_ffn_type(str(values["ffn_type"])),
        "qk_norm": bool(values["qk_norm"]),
        "temporal_pooling": pooling,
        "head_layers": head_layers,
        "dropout": float(values["dropout"]),
        "default_temperature": float(values["default_temperature"]),
        "portfolio_mode": portfolio_mode,
        "portfolio_output_mode": output_mode,
    }
    if output_mode == "learned_cash":
        contract["portfolio_output_contract"] = (
            "contextual_cash_gate_signed_direction_v1"
        )
    elif output_mode == "decoupled_entmax_cash":
        contract["portfolio_output_contract"] = "independent_selection_direction_cash_entmax_v1"
    elif output_mode == "decoupled_entmax_cash_v2":
        contract["portfolio_output_contract"] = "independent_selection_direction_unit_l1_cash_entmax_v2"
    elif output_mode == "score_entmax_scale_separated_cash_v2":
        contract["portfolio_output_contract"] = "score_entmax_scale_separated_cash_implicit_vjp_v2"
    elif output_mode == "score_entmax_global_cash":
        contract["portfolio_output_contract"] = "score_entmax_global_cash_v1"
    elif output_mode == "score_entmax_bounded_cash":
        contract["portfolio_output_contract"] = "score_entmax_bounded_cash_v1"
    elif output_mode == "score_entmax_log_cash":
        contract["portfolio_output_contract"] = "score_entmax_log_cash_v1"
    elif output_mode == "score_entmax_scale_separated_cash":
        contract["portfolio_output_contract"] = "score_entmax_scale_separated_cash_v1"
    elif output_mode == "score_entmax_cash_v2":
        contract["portfolio_output_contract"] = "score_entmax_cash_zero_gradient_v2"
    if not bool(values.get("sanitize_inputs", True)):
        contract["sanitize_inputs"] = False
    if bool(values.get("amp_native_position_add", False)):
        contract["amp_native_position_add"] = True
    if bool(values.get("temporal_self_attention_fast_path", False)):
        contract["temporal_self_attention_fast_path"] = True
    if head_layers > 0:
        contract["head_hidden_dim"] = int(values["head_hidden_dim"])
    if portfolio_mode == "long_short":
        contract["center_long_short_logits"] = bool(values["center_long_short_logits"])
    if output_mode == "activation_l1":
        contract["portfolio_activation"] = normalize_portfolio_activation(
            config.trading.portfolio_activation
        )

    categorical_indices = _feature_indices_from_patterns(
        feature_names,
        values.get("categorical_feature_names", []),
    )
    contract["categorical_feature_indices"] = categorical_indices
    if categorical_indices:
        contract["categorical_feature_names"] = [
            str(feature_names[index]) for index in categorical_indices
        ]
        contract["categorical_embedding_dim"] = max(
            1,
            int(values["categorical_embedding_dim"]),
        )
        contract["categorical_embedding_cardinality"] = max(
            2,
            int(values["categorical_embedding_cardinality"]),
        )

    temporal_layers = max(0, int(values["temporal_layers"]))
    if mode == "full":
        # Full attention does not execute temporal blocks, but the constructor
        # still materializes them.  Their count/FFN width therefore determine
        # whether strict state_dict loading is possible.
        if temporal_layers > 0:
            contract["checkpoint_only_temporal_blocks"] = {
                "layers": temporal_layers,
                "ffn_mult": int(values["temporal_ffn_mult"]),
            }
    else:
        contract["temporal_layers"] = temporal_layers
        if temporal_layers > 0:
            contract.update(
                {
                    "temporal_heads": int(values["temporal_heads"]),
                    "temporal_ffn_mult": int(values["temporal_ffn_mult"]),
                    "rope_temporal": bool(values["rope_temporal"]),
                }
            )
            if bool(values["rope_temporal"]):
                contract["rope_base"] = float(values["rope_base"])
            if pooling == "last":
                contract["temporal_query_mode"] = (
                    TransformerBasePortfolioModel._normalize_temporal_query_mode(
                        str(values["temporal_query_mode"])
                    )
                )

    if mode == "full":
        layers = max(0, int(values["joint_layers"]))
        contract["joint_layers"] = layers
        if layers > 0:
            contract["joint_heads"] = int(values["joint_heads"])
            contract["joint_ffn_mult"] = int(values["joint_ffn_mult"])
    elif mode == "axial":
        layers = max(0, int(values["cross_layers"]))
        contract["cross_layers"] = layers
        if layers > 0:
            contract["cross_heads"] = int(values["cross_heads"])
            contract["cross_ffn_mult"] = int(values["cross_ffn_mult"])
    elif mode in {"latent", "latent_only"}:
        contract.update(
            {
                "latent_layers": max(1, int(values["latent_layers"])),
                "num_latent_factors": max(1, int(values["num_latent_factors"])),
                "market_layers": max(1, int(values["market_layers"])),
                "cross_heads": int(values["cross_heads"]),
                "cross_ffn_mult": int(values["cross_ffn_mult"]),
            }
        )
        if mode == "latent":
            contract["num_market_tokens"] = max(1, int(values["num_market_tokens"]))
    elif mode == "market_token":
        contract.update(
            {
                "num_market_tokens": max(1, int(values["num_market_tokens"])),
                "market_layers": max(1, int(values["market_layers"])),
                "cross_heads": int(values["cross_heads"]),
                "cross_ffn_mult": int(values["cross_ffn_mult"]),
            }
        )
    return contract


def _sparse_forward_inference_compatibility(model_contract: Mapping[str, Any]) -> dict[str, str]:
    """Full-row v3 uses the same v4 projection; never relax optimizer resume.

    v4 adds aligned immutable date views, not a different full-row operation.
    Keep every feature, symbol, normalization and adjoint field exact. The
    inference-only validator below is the sole consumer of this candidate.
    """
    from stockagent.models.factorized_sparse_projection import FORWARD_CONTRACT
    from stockagent.data.factorized_sparse_rows import SPARSE_ROW_CONTRACT
    values = model_contract.get("model", {})
    if (FORWARD_CONTRACT != "full_schema_csr_fixed_row_fp32_date_view_forward_v4"
            or SPARSE_ROW_CONTRACT != "full_schema_csr_affine_stable_date_view_gpu_resident_v3"
            or values.get("factorized_sparse_projection_contract") != FORWARD_CONTRACT):
        return {}
    previous = {**model_contract, "model": {**values,
        "factorized_sparse_projection_contract": "full_schema_csr_fixed_row_fp32_forward_v3"}}
    return {"model": _stable_fingerprint(previous)}


def _checkpoint_model_values(
    config: ExperimentConfig,
    active_model: Mapping[str, Any],
    feature_names: Sequence[str],
) -> dict[str, Any]:
    config_name = str(active_model["config_name"])
    values = dict(active_model["values"])
    action_layout = {}
    if (normalize_execution_mode(config.trading.execution_mode)=="tw_stock_context_futures_portfolio"
            and config.data.tw_futures_portfolio_slot_count!=1936):
        from stockagent.data.tw_futures_portfolio_daily import futures_slot_layout_version
        action_layout=dict(futures_slot_count=config.data.tw_futures_portfolio_slot_count,
            futures_slot_layout_version=futures_slot_layout_version(config.data.tw_futures_portfolio_slot_count))
    if config_name == "transformer_base_portfolio":
        return {**_transformer_base_checkpoint_model_values(
            config,
            values,
            feature_names,
        ),**action_layout}

    contract = {
        name: value
        for name, value in values.items()
        if name not in _SCHEMA_4_MODEL_RUNTIME_FIELDS
    }
    effective_mode = _effective_model_portfolio_mode(config, config_name, values)
    contract.pop("portfolio_mode", None)
    contract["portfolio_mode"] = effective_mode
    output_mode: str | None = None
    if "portfolio_output_mode" in contract:
        output_mode = normalize_portfolio_output_mode(
            str(contract["portfolio_output_mode"])
        )
        contract["portfolio_output_mode"] = output_mode
        if output_mode == "learned_cash":
            contract["portfolio_output_contract"] = (
                "contextual_cash_gate_signed_direction_v1"
            )
        elif output_mode == "decoupled_entmax_cash":
            contract["portfolio_output_contract"] = "independent_selection_direction_cash_entmax_v1"
        elif output_mode == "decoupled_entmax_cash_v2":
            contract["portfolio_output_contract"] = "independent_selection_direction_unit_l1_cash_entmax_v2"
        elif output_mode == "score_entmax_scale_separated_cash_v2":
            contract["portfolio_output_contract"] = "score_entmax_scale_separated_cash_implicit_vjp_v2"
        elif output_mode == "score_entmax_global_cash":
            contract["portfolio_output_contract"] = "score_entmax_global_cash_v1"
        elif output_mode == "score_entmax_bounded_cash":
            contract["portfolio_output_contract"] = "score_entmax_bounded_cash_v1"
        elif output_mode == "score_entmax_log_cash":
            contract["portfolio_output_contract"] = "score_entmax_log_cash_v1"
        elif output_mode == "score_entmax_scale_separated_cash":
            contract["portfolio_output_contract"] = "score_entmax_scale_separated_cash_v1"
        elif output_mode == "score_entmax_cash_v2":
            contract["portfolio_output_contract"] = "score_entmax_cash_zero_gradient_v2"
    if output_mode in {None, "activation_l1"}:
        contract["portfolio_activation"] = normalize_portfolio_activation(
            config.trading.portfolio_activation
        )
    contract.update(action_layout)
    return contract


def _checkpoint_manifest(
    panel: PanelData,
    config: ExperimentConfig,
    *,
    include_data_content: bool = True,
    _model_scope_only: bool = False,
) -> dict[str, Any]:
    """Build a portable, content-addressed checkpoint compatibility manifest."""
    if _model_scope_only and include_data_content:
        raise ValueError("A model-scope manifest cannot include training data content")
    execution_mode = normalize_execution_mode(config.trading.execution_mode)
    dated_futures_source = None
    calendar_contract = getattr(config.trading, "tw_futures_account_calendar_contract", None)
    history_contract = getattr(config.trading, "tw_futures_feature_history_contract", None)
    history = getattr(panel, "feature_history", None)
    if history_contract is not None:
        from stockagent.data.futures_feature_history import CONTRACT, FuturesFeatureHistory
        if (history_contract != CONTRACT or calendar_contract != "dated_futures_account_calendar_v1"
                or not isinstance(history, FuturesFeatureHistory)):
            raise ValueError("futures feature history checkpoint requires its explicit history and account contracts")
        history.verify(panel)
    elif history is not None:
        raise ValueError("futures feature history cannot enter an unversioned checkpoint")
    if execution_mode == "tw_stock_context_futures_portfolio":
        daily = getattr(panel, "stock_context_futures_portfolio_daily", None)
        has_dated_source = daily is not None and (
            getattr(daily, "futures_account_calendar", None) is not None
            or getattr(daily, "account_only_integer_execution", None) is not None
        )
        if has_dated_source and calendar_contract != "dated_futures_account_calendar_v1":
            raise ValueError(
                "dual futures account calendar is not yet part of the checkpoint, "
                "training and report contract without explicit opt-in; refusing an incompatible resume or inference"
            )
        if calendar_contract is not None:
            if calendar_contract != "dated_futures_account_calendar_v1" or not has_dated_source:
                raise ValueError("dated futures account checkpoint requires its explicit calendar and event tape")
            if (config.trading.tw_futures_portfolio_capital_basis != "initial_margin"
                    or config.trading.tw_futures_portfolio_holding_policy != "carry"
                    or not config.trading.tw_futures_portfolio_integer_contracts
                    or config.trading.tw_futures_portfolio_decision_time not in {"08:45", "09:00"}
                    or not config.trading.tw_futures_portfolio_entry_clock_path
                    or config.training.loss_type not in {"log_utility", "trajectory_mgda_l2_parameter", "trajectory_mgda_l2_return", *FUTURES_MARKET_GROWTH_OBJECTIVES}
                    or not getattr(daily, "margin_contract_version", 0)):
                raise ValueError("dated futures account checkpoint requires its exact margin carry contract")
            from stockagent.training.futures_account_bridge import PreparedFuturesAccountSource
            dated_futures_source = PreparedFuturesAccountSource.from_daily(daily, panel.dates)
    elif calendar_contract is not None:
        raise ValueError("dated futures account checkpoint requires stock-context futures execution")
    carry_resume_compatible_release_ids: tuple[str, ...] = ()
    effective_short_open = (
        panel.can_short_open_mask
        if panel.can_short_open_mask is not None
        else panel.can_sell_mask
    )
    effective_short_open_at_open = (
        panel.can_short_open_open_mask
        if panel.can_short_open_open_mask is not None
        else (None if _model_scope_only else np.zeros_like(panel.tradable_mask, dtype=bool))
    )
    effective_force_cover = (
        panel.force_short_cover_mask
        if panel.force_short_cover_mask is not None
        else (None if _model_scope_only else np.zeros_like(panel.tradable_mask, dtype=bool))
    )
    effective_force_exit = (
        panel.force_exit_mask
        if panel.force_exit_mask is not None
        else (None if _model_scope_only else np.zeros_like(panel.tradable_mask, dtype=bool))
    )
    schema_2_force_exit_compatible = _model_scope_only or not bool(
        np.asarray(effective_force_exit, dtype=bool).any()
    )
    if include_data_content:
        fingerprint = partial(_panel_array_content_fingerprint, panel)
        panel_arrays = {
            "dates": fingerprint("dates", panel.dates),
            "features": fingerprint("features", panel.features),
            "returns_1d": fingerprint("returns_1d", panel.returns_1d),
            "tradable_mask": fingerprint("tradable_mask", panel.tradable_mask),
            "alive_mask": fingerprint("alive_mask", panel.alive_mask),
            "benchmark_returns": fingerprint(
                "benchmark_returns", panel.benchmark_returns
            ),
            "close_prices": fingerprint("close_prices", panel.close_prices),
            "daily_volumes": fingerprint("daily_volumes", panel.daily_volumes),
            "can_buy_mask": fingerprint("can_buy_mask", panel.can_buy_mask),
            "can_sell_mask": fingerprint("can_sell_mask", panel.can_sell_mask),
            "can_short_open_mask": fingerprint(
                "can_short_open_mask", effective_short_open
            ),
            "force_short_cover_mask": fingerprint(
                "force_short_cover_mask", effective_force_cover
            ),
            "force_exit_mask": fingerprint("force_exit_mask", effective_force_exit),
        }
        if history is not None:
            panel_arrays["futures_feature_history"] = history.fingerprint()
        if config.trading.tw_overnight_fixed_close_to_open:
            decision_tag = config.data.overnight_decision_time.replace(":", "")
            panel_arrays[f"overnight_{decision_tag}_available"] = fingerprint(
                f"overnight_{decision_tag}_available", panel.overnight_1325_available
            )
            panel_arrays[f"overnight_{decision_tag}_decision_prices"] = fingerprint(
                f"overnight_{decision_tag}_decision_prices",
                panel.overnight_decision_prices,
            )
            if config.data.overnight_1325_missing_price_policy == "same_session_close":
                panel_arrays[f"overnight_{decision_tag}_close_fallback_mask"] = fingerprint(
                    f"overnight_{decision_tag}_close_fallback_mask",
                    panel.overnight_1325_close_fallback_mask,
                )
            # Provenance records the local path in the run manifest; content
            # compatibility must survive moving the same source to another node.
            panel_arrays[f"overnight_{decision_tag}_source"] = (
                None if panel.overnight_1325_source is None else
                {key: value for key, value in panel.overnight_1325_source.items()
                 if key != "source_root"}
            )
        if execution_mode == "tw_day_trade":
            panel_arrays.update(
                {
                    "open_prices": fingerprint("open_prices", panel.open_prices),
                    "intraday_returns": fingerprint(
                        "intraday_returns", panel.intraday_returns
                    ),
                    "day_trade_eligible_mask": fingerprint(
                        "day_trade_eligible_mask", panel.day_trade_eligible_mask
                    ),
                    "day_trade_can_short_open_mask": fingerprint(
                        "day_trade_can_short_open_mask",
                        panel.day_trade_can_short_open_mask,
                    ),
                    "day_trade_can_buy_open_mask": fingerprint(
                        "day_trade_can_buy_open_mask",
                        panel.day_trade_can_buy_open_mask,
                    ),
                    "day_trade_can_sell_open_mask": fingerprint(
                        "day_trade_can_sell_open_mask",
                        panel.day_trade_can_sell_open_mask,
                    ),
                }
            )
            if panel.day_trade_minute_execution is not None:
                # The minute tape is an executor label, not a model feature,
                # but changing any event price/volume changes both the exact
                # objective and its STE gradient.  It therefore owns the same
                # resume boundary as prices, masks, and fees.
                panel_arrays["day_trade_minute_execution"] = (
                    _array_content_fingerprint(
                        panel.day_trade_minute_execution
                    )
                )
            carry_source = getattr(panel, "day_trade_carry_source", None)
            if carry_source is not None:
                panel_arrays["day_trade_carry_source"] = {
                    "release_id": str(carry_source.release_id),
                    "universe": _stable_fingerprint(list(carry_source.universe)),
                    "rows": int(len(carry_source)),
                }
                audit = getattr(carry_source, "audit_receipt", None)
                raw_predecessors = (
                    audit.get("resume_compatible_release_ids", ())
                    if isinstance(audit, Mapping)
                    else ()
                )
                if not isinstance(raw_predecessors, (list, tuple)):
                    raise ValueError(
                        "physical source resume-compatible releases must be a sequence"
                    )
                normalized_predecessors: list[str] = []
                for value in raw_predecessors:
                    release_id = str(value).strip()
                    prefix, separator, digest = release_id.partition(":")
                    if (
                        separator != ":"
                        or prefix != "tw-day-trade-carry"
                        or len(digest) != 64
                        or any(
                            character not in "0123456789abcdef"
                            for character in digest
                        )
                        or release_id == str(carry_source.release_id)
                    ):
                        raise ValueError(
                            "physical source resume-compatible release id is invalid: "
                            f"{release_id!r}"
                        )
                    normalized_predecessors.append(release_id)
                carry_resume_compatible_release_ids = tuple(
                    dict.fromkeys(normalized_predecessors)
                )
        if execution_mode in {"tw_index_futures_day", "tw_index_derivatives_day"}:
            futures_market = panel.index_futures_day_session
            if futures_market is None:
                raise ValueError(
                    "tw_index_futures_day checkpoint manifest requires futures data"
                )
            if (
                futures_market.rolling_buy_hold_log_returns is None
                or futures_market.rolling_buy_hold_tradable_mask is None
                or futures_market.front_month_roll_mask is None
            ):
                raise ValueError(
                    "tw_index_futures_day checkpoint manifest requires futures "
                    "data contract v2 rolling benchmark arrays"
                )
            panel_arrays.update(
                {
                    "index_futures_dates": _array_content_fingerprint(
                        futures_market.dates
                    ),
                    "index_futures_contract_months": _array_content_fingerprint(
                        futures_market.contract_months
                    ),
                    "index_futures_open_prices": _array_content_fingerprint(
                        futures_market.open_prices
                    ),
                    "index_futures_close_prices": _array_content_fingerprint(
                        futures_market.close_prices
                    ),
                    "index_futures_volumes": _array_content_fingerprint(
                        futures_market.volumes
                    ),
                    "index_futures_log_returns": _array_content_fingerprint(
                        futures_market.log_returns
                    ),
                    "index_futures_tradable_mask": _array_content_fingerprint(
                        futures_market.tradable_mask
                    ),
                    "index_futures_rolling_buy_hold_log_returns": (
                        _array_content_fingerprint(
                            futures_market.rolling_buy_hold_log_returns
                        )
                    ),
                    "index_futures_rolling_buy_hold_tradable_mask": (
                        _array_content_fingerprint(
                            futures_market.rolling_buy_hold_tradable_mask
                        )
                    ),
                    "index_futures_front_month_roll_mask": (
                        _array_content_fingerprint(
                            futures_market.front_month_roll_mask
                        )
                    ),
                }
            )
            if execution_mode == "tw_index_futures_day":
                context_features = panel.index_futures_candidate_features
                context_mask = panel.index_futures_candidate_mask
                context_symbols = panel.index_futures_context_symbols
                present = (
                    context_features is not None,
                    context_mask is not None,
                    context_symbols is not None,
                )
                if any(present) and not all(present):
                    raise ValueError(
                        "tw_index_futures_day checkpoint manifest requires a "
                        "complete ordered all-products futures context"
                    )
                if all(present):
                    panel_arrays.update(
                        {
                            "index_futures_context_features": _array_content_fingerprint(
                                context_features
                            ),
                            "index_futures_context_mask": _array_content_fingerprint(
                                context_mask
                            ),
                            "index_futures_context_symbols": _array_content_fingerprint(
                                np.asarray(context_symbols, dtype="U32")
                            ),
                        }
                    )
        if execution_mode == "tw_stock_context_futures_portfolio":
            daily = getattr(
                panel, "stock_context_futures_portfolio_daily", None
            )
            if daily is None:
                raise ValueError(
                    "stock-context futures checkpoint manifest requires its "
                    "causal sidecar"
                )
            if daily.intraday_session_mask is not None:
                panel_arrays["stock_context_futures_intraday_session_mask"] = _array_content_fingerprint(daily.intraday_session_mask)
            if daily.margin_session_mask is not None:
                panel_arrays["stock_context_futures_margin_session_mask"] = _array_content_fingerprint(daily.margin_session_mask)
            panel_arrays.update(
                {
                    "stock_context_futures_symbols": _array_content_fingerprint(
                        np.asarray(daily.symbols, dtype="U24")
                    ),
                    "stock_context_futures_candidate_features": (
                        _array_content_fingerprint(daily.candidate_features)
                    ),
                    "stock_context_futures_candidate_mask": (
                        _array_content_fingerprint(daily.candidate_mask)
                    ),
                    "stock_context_futures_holding_log_returns": (
                        _array_content_fingerprint(daily.holding_log_returns)
                    ),
                    "stock_context_futures_executable_mask": (
                        _array_content_fingerprint(daily.executable_mask)
                    ),
                    "stock_context_futures_must_liquidate_mask": (
                        _array_content_fingerprint(daily.must_liquidate_mask)
                    ),
                    "stock_context_futures_fee_rates": (
                        _array_content_fingerprint(
                            daily.fee_rate_per_open_notional
                        )
                    ),
                    "stock_context_futures_benchmark": (
                        _array_content_fingerprint(daily.benchmark_log_returns)
                    ),
                }
            )
            if daily.integer_execution is not None:
                panel_arrays["stock_context_futures_integer_execution"] = (
                    _array_content_fingerprint(daily.integer_execution)
                )
            if dated_futures_source is not None:
                panel_arrays["stock_context_futures_account_source"] = {
                    "version": calendar_contract,
                    "calendar_fingerprint": dated_futures_source.calendar.fingerprint,
                    "source_fingerprint": dated_futures_source.fingerprint,
                }
            if daily.intraday_execution is not None:
                panel_arrays["stock_context_futures_intraday_execution"] = (
                    _array_content_fingerprint(daily.intraday_execution)
                )
            if daily.carry_valuation_quarantine_mask is not None:
                panel_arrays["stock_context_futures_carry_valuation_quarantine"] = (
                    _array_content_fingerprint(
                        daily.carry_valuation_quarantine_mask
                    )
                )
        if execution_mode == "tw_index_derivatives_day":
                option_chain = panel.index_options_chain_day_session
                candidates = panel.index_derivatives_day_candidates
                if option_chain is None or candidates is None:
                    raise ValueError(
                        "tw_index_derivatives_day checkpoint manifest requires "
                        "full-chain option data and causal candidates"
                    )
                tenor_panel = futures_market.require_tenor_panel()
                panel_arrays.update(
                    {
                        "index_futures_tenor_contract_months": _array_content_fingerprint(
                            tenor_panel[0]
                        ),
                        "index_futures_tenor_open_close": _array_content_fingerprint(
                            np.stack((tenor_panel[1], tenor_panel[4]), axis=-1)
                        ),
                        "index_futures_tenor_tradable_mask": _array_content_fingerprint(
                            tenor_panel[7]
                        ),
                        "index_options_chain_offsets": _array_content_fingerprint(
                            option_chain.row_offsets
                        ),
                        "index_options_chain_slots": _array_content_fingerprint(
                            option_chain.slot_indices
                        ),
                        "index_options_chain_series": _array_content_fingerprint(
                            option_chain.option_series
                        ),
                        "index_options_chain_strikes": _array_content_fingerprint(
                            option_chain.strikes
                        ),
                        "index_options_chain_open_close": _array_content_fingerprint(
                            np.column_stack(
                                (option_chain.open_prices, option_chain.close_prices)
                            )
                        ),
                        "index_derivatives_futures_contract_months": _array_content_fingerprint(
                            candidates.futures_contract_months
                        ),
                        "index_derivatives_candidate_mask": _array_content_fingerprint(
                            candidates.candidate_mask()
                        ),
                        "index_derivatives_candidate_features": _array_content_fingerprint(
                            candidates.option_candidate_features
                        ),
                        "index_derivatives_simple_returns": _array_content_fingerprint(
                            candidates.simple_returns()
                        ),
                        "index_derivatives_option_sparse_indices": _array_content_fingerprint(
                            candidates.option_sparse_indices
                        ),
                    }
                )
        if execution_mode in TW_CARRYING_EXECUTION_MODES:
            uses_full_avoidance = (
                config.trading.tw_corporate_action_mode == "avoid"
                and panel.corporate_action_avoidance_mask is not None
            )
            action_mask_name = (
                "corporate_action_avoidance_mask"
                if uses_full_avoidance
                else "unresolved_corporate_action_mask"
            )
            action_mask = (
                panel.corporate_action_avoidance_mask
                if uses_full_avoidance
                else panel.unresolved_corporate_action_mask
            )
            panel_arrays.update(
                {
                    "can_short_open_open_mask": fingerprint(
                        "can_short_open_open_mask",
                        effective_short_open_at_open,
                    ),
                    "corporate_action_execution_mask": fingerprint(
                        action_mask_name,
                        action_mask,
                    ),
                    "short_margin_rate": fingerprint(
                        "short_margin_rate", panel.short_margin_rate
                    ),
                }
            )
            if config.trading.tw_corporate_action_mode == "exact":
                panel_arrays.update(
                    {
                        "cash_dividend_yield": fingerprint(
                            "cash_dividend_yield", panel.cash_dividend_yield
                        ),
                        "cash_dividend_payment_delay_sessions": (
                            fingerprint(
                                "cash_dividend_payment_delay_sessions",
                                panel.cash_dividend_payment_delay_sessions,
                            )
                        ),
                    }
                )
            if bool(config.trading.tw_short_capacity_limit_enabled):
                # Capacity changes optimizer trajectories only when the
                # explicit broker-inventory ceiling is active.
                panel_arrays["short_capacity_shares"] = fingerprint(
                    "short_capacity_shares", panel.short_capacity_shares
                )
        schema_2_panel_arrays = {
            name: value
            for name, value in panel_arrays.items()
            if name != "force_exit_mask"
        }
        schema_3_without_force_exit_panel_arrays = dict(schema_2_panel_arrays)
    else:
        panel_arrays = {"omitted_for_inference": True}
        schema_2_panel_arrays = dict(panel_arrays)
        schema_3_without_force_exit_panel_arrays = dict(panel_arrays)
    preprocessing_contract = {
        "benchmark_name": str(config.data.benchmark_name),
        "security_filter": str(config.data.security_filter),
        "usd_only_trading_pairs": bool(config.data.usd_only_trading_pairs),
        "tradable_mode": str(config.data.tradable_mode),
        "trading_volume_policy": str(config.data.trading_volume_policy),
        "use_external_features": bool(config.data.use_external_features),
        "external_feature_path": str(config.data.external_feature_path),
        "external_market_symbol": str(config.data.external_market_symbol),
        "use_tw_public_features": bool(config.data.use_tw_public_features),
        "use_tw_public_rules": bool(config.data.use_tw_public_rules),
        "tw_public_market_symbol": str(config.data.tw_public_market_symbol),
        "feature_include": list(config.data.feature_include),
        "feature_exclude": list(config.data.feature_exclude),
    }
    if config.data.crypto_exchange_scope:
        # Opt-in only: pin venue identity without changing legacy fingerprints.
        preprocessing_contract["crypto_exchange_scope"] = str(
            config.data.crypto_exchange_scope
        )
        if config.data.crypto_information_scope != "venue_only":
            preprocessing_contract["crypto_information_scope"] = str(
                config.data.crypto_information_scope
            )
    if not bool(config.data.day_trade_minute_execution_allow_daily_proxy):
        # True is the historical hybrid-loader behavior and remains omitted for
        # checkpoint compatibility.  Strict no-proxy mode changes the label
        # domain and is therefore an explicit preprocessing contract.
        preprocessing_contract["day_trade_minute_execution_allow_daily_proxy"] = (
            False
        )
    proxy_price_policy = config.data.day_trade_minute_execution_daily_proxy_price_policy
    if proxy_price_policy != "legacy_adverse_tick":
        preprocessing_contract["day_trade_minute_execution_daily_proxy_price_policy"] = proxy_price_policy
    if config.data.feature_zero_fill:
        preprocessing_contract["feature_zero_fill"] = list(
            config.data.feature_zero_fill
        )
    if config.data.feature_availability_indicators:
        preprocessing_contract["feature_availability_indicators"] = list(
            config.data.feature_availability_indicators
        )
    if config.data.day_trade_physical_public_feature_path is not None:
        preprocessing_contract["day_trade_physical_public_feature_path"] = str(
            config.data.day_trade_physical_public_feature_path
        )
    if any(name.startswith("twpub_xbrl_tifrs_") for name in panel.feature_names):
        preprocessing_contract["tifrs_max_carry_days"] = _TIFRS_MAX_CARRY_DAYS
        preprocessing_contract["tifrs_carry_contract_version"] = 2
    if config.data.feature_shift_next_session:
        preprocessing_contract["feature_shift_next_session"] = list(
            config.data.feature_shift_next_session
        )
    if config.data.tw_public_feature_cutoff != "regular_close":
        preprocessing_contract["tw_public_feature_cutoff"] = (
            config.data.tw_public_feature_cutoff
        )
    if config.data.allow_same_close_feature_approximation:
        preprocessing_contract["allow_same_close_feature_approximation"] = True
    schema_2_preprocessing_contract = {
        name: value
        for name, value in preprocessing_contract.items()
        if name != "use_tw_public_rules"
    }
    data_schema_contract = {
        "symbols": [str(symbol) for symbol in panel.symbols],
        "feature_names": [str(name) for name in panel.feature_names],
        "preprocessing": preprocessing_contract,
    }
    if calendar_contract is not None:
        data_schema_contract["futures_account_calendar_contract"] = calendar_contract
    if history_contract is not None:
        data_schema_contract["futures_feature_history_contract"] = history_contract
    data_contract = {
        **data_schema_contract,
        "panel_arrays": panel_arrays,
    }
    physical_source_extension_fingerprints: list[dict[str, str]] = []
    if carry_resume_compatible_release_ids:
        for predecessor_release_id in carry_resume_compatible_release_ids:
            predecessor_panel_arrays = dict(panel_arrays)
            predecessor_source = dict(
                predecessor_panel_arrays["day_trade_carry_source"]
            )
            predecessor_source["release_id"] = predecessor_release_id
            predecessor_panel_arrays["day_trade_carry_source"] = predecessor_source
            predecessor_data_contract = {
                **data_schema_contract,
                "panel_arrays": predecessor_panel_arrays,
            }
            physical_source_extension_fingerprints.append(
                {"data": _stable_fingerprint(predecessor_data_contract)}
            )
    schema_2_data_schema_contract = {
        "symbols": [str(symbol) for symbol in panel.symbols],
        "feature_names": [str(name) for name in panel.feature_names],
        "preprocessing": schema_2_preprocessing_contract,
    }
    schema_2_data_contract = {
        **schema_2_data_schema_contract,
        "panel_arrays": schema_2_panel_arrays,
    }
    schema_3_without_force_exit_data_contract = {
        **data_schema_contract,
        "panel_arrays": schema_3_without_force_exit_panel_arrays,
    }
    active_model = _active_model_config(config)
    symbols = [str(symbol) for symbol in panel.symbols]
    feature_names = [str(name) for name in panel.feature_names]
    model_contract = {
        "model_name": active_model.get("contract_name", active_model["config_name"]),
        "model": _checkpoint_model_values(config, active_model, feature_names),
        "lookback": int(config.training.lookback),
        "num_symbols": int(panel.num_symbols),
        "num_features": int(len(panel.feature_names)),
        "symbols": symbols,
        "feature_names": feature_names,
    }
    if "contract_version" in active_model:
        model_contract["contract_version"] = int(active_model["contract_version"])
    schema_4_pre_external_source_fingerprints: dict[str, str] = {}
    if not bool(config.data.use_external_features):
        # These fields were added to schema 4 after TW-public checkpoints had
        # already been emitted.  When the generic external-feature channel is
        # disabled they cannot affect tensors, so preserve exact compatibility
        # with those checkpoints without weakening the enabled-channel gate.
        historical_preprocessing = dict(preprocessing_contract)
        for name in (
            "use_external_features",
            "external_feature_path",
            "external_market_symbol",
        ):
            historical_preprocessing.pop(name, None)
        historical_data_schema = {
            **data_schema_contract,
            "preprocessing": historical_preprocessing,
        }
        historical_data_contract = {
            **historical_data_schema,
            "panel_arrays": panel_arrays,
        }
        schema_4_pre_external_source_fingerprints.update(
            {
                "data": _stable_fingerprint(historical_data_contract),
                "data_schema": _stable_fingerprint(historical_data_schema),
            }
        )
    schema_4_pre_minute_tape_fingerprints: dict[str, str] = {}
    schema_4_pre_external_and_minute_tape_fingerprints: dict[str, str] = {}
    if (
        bool(config.data.day_trade_minute_execution_allow_daily_proxy)
        and proxy_price_policy == "legacy_adverse_tick"
        and "day_trade_minute_execution" in panel_arrays
    ):
        # Hybrid v8 checkpoints predate content-addressing of the minute label.
        # Preserve resume compatibility only for that unchanged legacy proxy
        # contract.  Strict no-proxy experiments never enter this branch.
        historical_panel_arrays = dict(panel_arrays)
        historical_panel_arrays.pop("day_trade_minute_execution", None)
        historical_data_contract = {
            **data_schema_contract,
            "panel_arrays": historical_panel_arrays,
        }
        schema_4_pre_minute_tape_fingerprints["data"] = _stable_fingerprint(
            historical_data_contract
        )
        if not bool(config.data.use_external_features):
            combined_preprocessing = dict(preprocessing_contract)
            for name in (
                "use_external_features",
                "external_feature_path",
                "external_market_symbol",
            ):
                combined_preprocessing.pop(name, None)
            combined_data_contract = {
                **data_schema_contract,
                "preprocessing": combined_preprocessing,
                "panel_arrays": historical_panel_arrays,
            }
            schema_4_pre_external_and_minute_tape_fingerprints["data"] = (
                _stable_fingerprint(combined_data_contract)
            )
    schema_4_pre_projection_scale_fingerprints: dict[str, str] = {}
    if not bool(model_contract["model"].get("projection_l1_scale_by_active_count")):
        # False is the historical model behavior.  A checkpoint written before
        # the explicit field existed is compatible only with that default.
        historical_model_values = dict(model_contract["model"])
        historical_model_values.pop("projection_l1_scale_by_active_count", None)
        historical_model_contract = {
            **model_contract,
            "model": historical_model_values,
        }
        schema_4_pre_projection_scale_fingerprints["model"] = (
            _stable_fingerprint(historical_model_contract)
        )
    schema_4_with_inactive_futures_fields_fingerprints: dict[str, str] = {}
    if (
        "futures_denomination_aware_output" not in model_contract["model"]
        and "futures_current_open_feature" not in model_contract["model"]
    ):
        # Some schema-4 cash-equity checkpoints were written after the generic
        # Transformer config gained these futures switches but before inactive
        # defaults were projected out.  Reconstruct only those two explicit
        # false values.  Any enabled futures branch or any other model change
        # still has a different fingerprint and fails closed.
        historical_model_values = dict(model_contract["model"])
        historical_model_values.update(
            {
                "futures_denomination_aware_output": False,
                "futures_current_open_feature": False,
            }
        )
        historical_model_contract = {
            **model_contract,
            "model": historical_model_values,
        }
        schema_4_with_inactive_futures_fields_fingerprints["model"] = (
            _stable_fingerprint(historical_model_contract)
        )
    schema_4_with_inactive_causal_feature_fields_fingerprints: dict[str, str] = {}
    if "causal_feature_rms_normalization" not in model_contract["model"]:
        # A short-lived schema-4 runtime serialized the new normalization
        # controls even when the branch was disabled. Accept that spelling,
        # but never normalize an enabled branch away.
        historical_model_values = dict(model_contract["model"])
        historical_model_values.update(
            {
                "causal_feature_rms_normalization": False,
                "causal_feature_min_active_dates": 1,
                "causal_feature_scale_epsilon": 1e-6,
            }
        )
        historical_model_contract = {
            **model_contract,
            "model": historical_model_values,
        }
        schema_4_with_inactive_causal_feature_fields_fingerprints["model"] = (
            _stable_fingerprint(historical_model_contract)
        )
    if _model_scope_only:
        # Build the exact same current/compatible fingerprints, not a cached
        # acceptance decision. Model-scope validation never consumes training,
        # labels, evaluation or resume contracts. Legacy checkpoint schemas
        # still use the full builder through build_inference_checkpoint_manifest.
        return {
            "schema_version": 4,
            "validation_scope": "model",
            "contracts": {"data": data_contract, "model": model_contract},
            "fingerprints": {
                "data_schema": _stable_fingerprint(data_schema_contract),
                "model": _stable_fingerprint(model_contract),
            },
            "compatibility_fingerprints": {
                "schema_4_sparse_forward_inference_only": _sparse_forward_inference_compatibility(model_contract),
                "schema_4_pre_external_feature_source": {
                    name: value
                    for name, value in schema_4_pre_external_source_fingerprints.items()
                    if name == "data_schema"
                },
                "schema_4_pre_projection_l1_active_count_scale": (
                    schema_4_pre_projection_scale_fingerprints
                ),
                "schema_4_with_inactive_futures_fields": (
                    schema_4_with_inactive_futures_fields_fingerprints
                ),
                "schema_4_with_inactive_causal_feature_fields": (
                    schema_4_with_inactive_causal_feature_fields_fingerprints
                ),
            },
        }
    schema_3_model_contract = {
        "model_name": active_model.get("contract_name", active_model["config_name"]),
        "model": _schema_3_checkpoint_model_values(active_model),
        "lookback": int(config.training.lookback),
        "num_symbols": int(panel.num_symbols),
        "num_features": int(len(panel.feature_names)),
        "symbols": symbols,
        "feature_names": feature_names,
    }
    walk_forward_contract = asdict(config.walk_forward)
    boundary_mode = walk_forward_contract.pop('year_boundary_mode', 'calendar')
    if boundary_mode != 'calendar':
        walk_forward_contract['year_boundary_mode'] = boundary_mode
        walk_forward_contract['year_boundary_offset_sessions'] = int(config.training.lookback)
    pre_lookback_context_walk_forward_contract = dict(walk_forward_contract)
    # Checkpoint schemas 1-4 existed before cross-split feature context was a
    # configurable contract. Their only honest interpretation is today's
    # split_only + no context-only panel years default.
    pre_lookback_context_walk_forward_contract.pop("lookback_context", None)
    pre_lookback_context_walk_forward_contract.pop("split_start_year", None)
    uses_historical_lookback_defaults = (
        normalize_lookback_context(config.walk_forward.lookback_context) == "split_only"
        and config.walk_forward.split_start_year is None
    )
    historical_walk_forward_contract = (
        pre_lookback_context_walk_forward_contract
        if uses_historical_lookback_defaults
        else walk_forward_contract
    )
    contracts = {
        "data": data_contract,
        "model": model_contract,
        "training": _training_checkpoint_contract(config),
        "evaluation": _evaluation_checkpoint_contract(config),
        "trading": _trading_checkpoint_contract(config),
        "walk_forward": walk_forward_contract,
    }
    fingerprints = {
        name: _stable_fingerprint(contract) for name, contract in contracts.items()
    }
    fingerprints["data_schema"] = _stable_fingerprint(data_schema_contract)
    schema_4_with_inactive_flat_cash_guard_fingerprints: dict[str, str] = {}
    if (
        not bool(
            config.training.pretrained_initialization_require_improvement_over_flat_cash
        )
        and "fold_continuation" in contracts["training"]
    ):
        # A few schema-4 checkpoints may have been emitted while the newly
        # introduced inactive default was serialized explicitly. Reconstruct
        # exactly that one representation. True remains a distinct contract.
        explicit_false_training_contract = dict(contracts["training"])
        explicit_false_fold_continuation = dict(
            explicit_false_training_contract["fold_continuation"]
        )
        explicit_false_fold_continuation[
            "pretrained_initialization_require_improvement_over_flat_cash"
        ] = False
        explicit_false_training_contract["fold_continuation"] = (
            explicit_false_fold_continuation
        )
        schema_4_with_inactive_flat_cash_guard_fingerprints["training"] = (
            _stable_fingerprint(explicit_false_training_contract)
        )
    settings_fingerprint = _stable_fingerprint(
        {name: fingerprints[name] for name in contracts if name != "data"}
    )
    legacy_data_contract = {
        "symbols": [str(symbol) for symbol in panel.symbols],
        "feature_names": [str(name) for name in panel.feature_names],
        "lookback": int(config.training.lookback),
        "tradable_mode": str(config.data.tradable_mode),
        "feature_include": list(config.data.feature_include),
        "feature_exclude": list(config.data.feature_exclude),
        "use_external_features": bool(config.data.use_external_features),
        "use_tw_public_features": bool(config.data.use_tw_public_features),
    }
    legacy_intervals = ("epoch", "step", "batch")
    legacy_setting_contracts = {
        interval: _legacy_checkpoint_setting_contract(
            config,
            active_model,
            legacy_lr_scheduler_interval=interval,
        )
        for interval in legacy_intervals
    }
    legacy_setting_contract = legacy_setting_contracts["epoch"]
    configuration_snapshot = _configuration_fingerprint_snapshot(config)

    schema_3_contracts = {
        "data": data_contract,
        "model": schema_3_model_contract,
        "training": _training_checkpoint_contract_schema_3(config),
        "evaluation": _evaluation_checkpoint_contract(config),
        "trading": _trading_checkpoint_contract_schema_3(config),
        "walk_forward": historical_walk_forward_contract,
    }
    schema_3_fingerprints = {
        name: _stable_fingerprint(contract)
        for name, contract in schema_3_contracts.items()
    }
    schema_3_fingerprints["data_schema"] = _stable_fingerprint(data_schema_contract)
    schema_3_interval_fingerprints: dict[str, dict[str, str]] = {}
    schema_3_interval_contracts: dict[str, dict[str, Any]] = {}
    for interval in legacy_intervals[1:]:
        interval_contracts = dict(schema_3_contracts)
        interval_contracts["training"] = _training_checkpoint_contract_schema_3(
            config,
            legacy_lr_scheduler_interval=interval,
        )
        interval_fingerprints = dict(schema_3_fingerprints)
        interval_fingerprints["training"] = _stable_fingerprint(
            interval_contracts["training"]
        )
        schema_3_interval_contracts[interval] = interval_contracts
        schema_3_interval_fingerprints[interval] = interval_fingerprints
    schema_3_without_force_exit_contracts = dict(schema_3_contracts)
    schema_3_without_force_exit_contracts["data"] = (
        schema_3_without_force_exit_data_contract
    )
    schema_3_without_force_exit_fingerprints = dict(schema_3_fingerprints)
    schema_3_without_force_exit_fingerprints["data"] = _stable_fingerprint(
        schema_3_without_force_exit_data_contract
    )

    schema_2_contracts = dict(schema_3_contracts)
    schema_2_contracts["data"] = schema_2_data_contract
    schema_2_contracts["training"] = _training_checkpoint_contract_schema_2(config)
    schema_2_contracts["trading"] = _trading_checkpoint_contract_schema_2(config)
    schema_2_fingerprints = dict(schema_3_fingerprints)
    schema_2_fingerprints["data"] = _stable_fingerprint(schema_2_data_contract)
    schema_2_fingerprints["data_schema"] = _stable_fingerprint(
        schema_2_data_schema_contract
    )
    schema_2_fingerprints["training"] = _stable_fingerprint(
        schema_2_contracts["training"]
    )
    schema_2_fingerprints["trading"] = _stable_fingerprint(
        schema_2_contracts["trading"]
    )
    schema_2_interval_fingerprints: dict[str, dict[str, str]] = {}
    schema_2_interval_contracts: dict[str, dict[str, Any]] = {}
    for interval in legacy_intervals[1:]:
        interval_contracts = dict(schema_2_contracts)
        interval_contracts["training"] = _training_checkpoint_contract_schema_2(
            config,
            legacy_lr_scheduler_interval=interval,
        )
        interval_fingerprints = dict(schema_2_fingerprints)
        interval_fingerprints["training"] = _stable_fingerprint(
            interval_contracts["training"]
        )
        schema_2_interval_contracts[interval] = interval_contracts
        schema_2_interval_fingerprints[interval] = interval_fingerprints
    schema_4_pre_lookback_context_fingerprints: dict[str, str] = {}
    if uses_historical_lookback_defaults:
        schema_4_pre_lookback_context_fingerprints = dict(fingerprints)
        schema_4_pre_lookback_context_fingerprints["walk_forward"] = (
            _stable_fingerprint(pre_lookback_context_walk_forward_contract)
        )
    return {
        "schema_version": 4,
        "contracts": contracts,
        "fingerprints": fingerprints,
        # Preserve the complete submitted configuration for audit/debugging.
        # Resume compatibility is checked through the semantic layers above so
        # machine-local runner/output paths do not make a portable checkpoint
        # unreadable on another host.
        "configuration": configuration_snapshot,
        "configuration_fingerprint": _stable_fingerprint(configuration_snapshot),
        "compatibility_fingerprints": {
            "schema_4_sparse_forward_inference_only": _sparse_forward_inference_compatibility(model_contract),
            "schema_4_physical_source_domain_extensions": (
                physical_source_extension_fingerprints
            ),
            "schema_4_pre_lookback_context": schema_4_pre_lookback_context_fingerprints,
            "schema_4_pre_external_feature_source": (
                schema_4_pre_external_source_fingerprints
            ),
            "schema_4_pre_projection_l1_active_count_scale": (
                schema_4_pre_projection_scale_fingerprints
            ),
            "schema_4_with_inactive_futures_fields": (
                schema_4_with_inactive_futures_fields_fingerprints
            ),
            "schema_4_with_inactive_flat_cash_guard": (
                schema_4_with_inactive_flat_cash_guard_fingerprints
            ),
            "schema_4_with_inactive_causal_feature_fields": (
                schema_4_with_inactive_causal_feature_fields_fingerprints
            ),
            "schema_4_pre_minute_tape_fingerprint": (
                schema_4_pre_minute_tape_fingerprints
            ),
            "schema_4_pre_external_and_minute_tape_fingerprint": (
                schema_4_pre_external_and_minute_tape_fingerprints
            ),
            "schema_3": schema_3_fingerprints,
            "schema_3_without_force_exit": schema_3_without_force_exit_fingerprints,
            "schema_3_lr_interval_step": schema_3_interval_fingerprints["step"],
            "schema_3_lr_interval_batch": schema_3_interval_fingerprints["batch"],
            "schema_2": schema_2_fingerprints,
            "schema_2_lr_interval_step": schema_2_interval_fingerprints["step"],
            "schema_2_lr_interval_batch": schema_2_interval_fingerprints["batch"],
        },
        "compatibility_contracts": {
            "schema_3": schema_3_contracts,
            "schema_3_without_force_exit": schema_3_without_force_exit_contracts,
            "schema_3_lr_interval_step": schema_3_interval_contracts["step"],
            "schema_3_lr_interval_batch": schema_3_interval_contracts["batch"],
            "schema_2": schema_2_contracts,
            "schema_2_lr_interval_step": schema_2_interval_contracts["step"],
            "schema_2_lr_interval_batch": schema_2_interval_contracts["batch"],
        },
        "compatibility_constraints": {
            "schema_1": {
                "force_exit_mask_is_empty": schema_2_force_exit_compatible,
                "amp_feature_cache_disabled": not bool(
                    config.training.cache_train_features_in_amp_dtype
                ),
                "execution_mode_is_naive": str(config.trading.execution_mode)
                == "naive",
            },
            "schema_2": {
                # Schema 2 predates terminal-exit events. It is safe to resume
                # only when the current panel would not exercise that new rule.
                "force_exit_mask_is_empty": schema_2_force_exit_compatible,
                "amp_feature_cache_disabled": not bool(
                    config.training.cache_train_features_in_amp_dtype
                ),
                "execution_mode_is_naive": str(config.trading.execution_mode)
                == "naive",
            },
            "schema_3": {
                "amp_feature_cache_disabled": not bool(
                    config.training.cache_train_features_in_amp_dtype
                ),
                "execution_mode_is_naive": str(config.trading.execution_mode)
                == "naive",
            },
            "schema_3_without_force_exit": {
                "force_exit_mask_is_empty": schema_2_force_exit_compatible,
                "amp_feature_cache_disabled": not bool(
                    config.training.cache_train_features_in_amp_dtype
                ),
                "execution_mode_is_naive": str(config.trading.execution_mode)
                == "naive",
            },
        },
        # Stable aliases keep old tooling readable while layered validation
        # uses the independently actionable layer fingerprints above.
        "data_fingerprint": fingerprints["data"],
        "settings_fingerprint": settings_fingerprint,
        "legacy_fingerprints": {
            "data_fingerprint": _stable_fingerprint(legacy_data_contract),
            "settings_fingerprint": _stable_fingerprint(legacy_setting_contract),
        },
        "legacy_settings_compatibility_fingerprints": [
            _stable_fingerprint(legacy_setting_contracts[interval])
            for interval in legacy_intervals
        ],
    }


def _validate_checkpoint_fold_contract(
    checkpoint: Mapping[str, Any],
    *,
    checkpoint_path: Path,
    expected_fold: WalkForwardFold | None,
    expected_train_years: Sequence[int] | None,
) -> None:
    if expected_fold is not None:
        fold_fields = {
            "fold_id": int(expected_fold.fold_id),
            "train_years": [int(year) for year in expected_fold.train_years],
            "val_years": [int(year) for year in expected_fold.val_years],
            "test_years": [int(year) for year in expected_fold.test_years],
        }
        fold_mismatches = [
            name for name, value in fold_fields.items() if checkpoint.get(name) != value
        ]
        if fold_mismatches:
            details = ", ".join(
                f"{name}: saved={checkpoint.get(name)} current={fold_fields[name]}"
                for name in fold_mismatches
            )
            raise RuntimeError(
                f"Checkpoint fold contract mismatch ({details}): {checkpoint_path}."
            )
    elif expected_train_years is not None:
        years = [int(year) for year in expected_train_years]
        if checkpoint.get("train_years") != years:
            raise RuntimeError(
                "Checkpoint training-year contract mismatch "
                f"(saved={checkpoint.get('train_years')} current={years}): {checkpoint_path}."
            )


def _validate_checkpoint_manifest(
    checkpoint: Mapping[str, Any],
    expected: Mapping[str, Any],
    *,
    checkpoint_path: Path,
    scope: str = "resume",
    expected_fold: WalkForwardFold | None = None,
    expected_train_years: Sequence[int] | None = None,
) -> None:
    _validate_checkpoint_fold_contract(
        checkpoint,
        checkpoint_path=checkpoint_path,
        expected_fold=expected_fold,
        expected_train_years=expected_train_years,
    )
    normalized_scope = str(scope).strip().lower().replace("-", "_")
    scopes = {
        "resume": (
            "data",
            "model",
            "training",
            "evaluation",
            "trading",
            "walk_forward",
        ),
        "artifact": (
            "data",
            "model",
            "training",
            "evaluation",
            "trading",
            "walk_forward",
        ),
        # New dates and labels are expected at inference time. Preserve the
        # feature/universe and model semantics without hashing future rows.
        "inference": ("data_schema", "model"),
        "model": ("data_schema", "model"),
    }
    if normalized_scope not in scopes:
        raise ValueError(f"Unknown checkpoint validation scope: {scope!r}")
    model_scope_only = expected.get("validation_scope") == "model"
    if model_scope_only and normalized_scope not in {"inference", "model"}:
        raise ValueError("A model-scope manifest cannot validate resume or artifacts")

    actual = checkpoint.get("experiment_manifest")
    reference_epochs = expected.get("contracts", {}).get("training", {}).get(
        "validation_and_stopping", {}).get("early_stopping_reference_epochs", 0)
    expected_calendar = expected.get("contracts", {}).get("data", {}).get(
        "futures_account_calendar_contract")
    continuation = expected.get("contracts", {}).get("training", {}).get("fold_continuation", {})
    new_day_trade_training = any(continuation.get(name) for name in (
        "day_trade_training_annual_episodes", "day_trade_sub_lot_recovery",
        "day_trade_annual_episode_sharding",
    ))
    if actual is None:
        if reference_epochs and normalized_scope in {"resume", "artifact"}:
            raise RuntimeError("legacy checkpoint lacks the early-stopping reference contract")
        if expected_calendar is not None:
            raise RuntimeError("checkpoint lacks the dated futures account calendar contract")
        if model_scope_only:
            raise RuntimeError("A model-scope manifest requires a schema-4 checkpoint")
        if normalized_scope in {"resume", "artifact"} and new_day_trade_training:
            raise RuntimeError(
                "Legacy checkpoint cannot resume the new day-trade training contract; "
                "annual accounts and sub-lot gradients require a fresh training run: "
                f"{checkpoint_path}. Model-weight transfer remains available."
            )
        expected_execution_mode = normalize_execution_mode(
            expected.get("contracts", {})
            .get("trading", {})
            .get("execution_mode", "naive")
        )
        if (
            normalized_scope in {"resume", "artifact"}
            and expected_execution_mode != "naive"
        ):
            raise RuntimeError(
                "Legacy checkpoint without a semantic manifest predates the "
                f"{expected_execution_mode} execution contract and cannot safely "
                f"resume or regenerate canonical artifacts: {checkpoint_path}. "
                "Use it for inference only or start a fresh training run."
            )
        amp_feature_cache_enabled = bool(
            expected.get("contracts", {})
            .get("training", {})
            .get("precision", {})
            .get("cache_train_features_in_amp_dtype", False)
        )
        if normalized_scope in {"resume", "artifact"} and amp_feature_cache_enabled:
            raise RuntimeError(
                "Legacy checkpoint without a semantic manifest cannot safely resume "
                "with cache_train_features_in_amp_dtype=true because its feature-storage "
                f"precision was not fingerprinted: {checkpoint_path}. Start a fresh training run."
            )
        print(
            f"[checkpoint] legacy checkpoint has no fingerprint; loading compatibly: {checkpoint_path}"
        )
        return
    if not isinstance(actual, Mapping):
        raise RuntimeError(
            f"Checkpoint experiment_manifest must be a mapping, got {type(actual).__name__}: "
            f"{checkpoint_path}."
        )
    actual_calendar = actual.get("contracts", {}).get("data", {}).get(
        "futures_account_calendar_contract")
    if actual_calendar != expected_calendar:
        raise RuntimeError("checkpoint dated futures account calendar contract differs")

    try:
        actual_schema = int(actual.get("schema_version", 1))
    except (TypeError, ValueError) as exc:
        raise RuntimeError(
            f"Checkpoint manifest schema_version is invalid: {checkpoint_path}."
        ) from exc
    if actual_schema not in {1, 2, 3, 4}:
        raise RuntimeError(
            "Unsupported checkpoint manifest schema "
            f"{actual_schema}: {checkpoint_path}. This runtime supports schemas 1 through 4; "
            "use a runtime that understands the saved schema instead of guessing compatibility."
        )
    if model_scope_only and actual_schema != 4:
        raise RuntimeError("A model-scope manifest requires a schema-4 checkpoint")
    if actual_schema < 4 and normalized_scope in {"resume", "artifact"}:
        if reference_epochs:
            raise RuntimeError("legacy checkpoint predates the early-stopping reference contract")
        if new_day_trade_training:
            raise RuntimeError(
                f"Schema {actual_schema} checkpoint predates the new day-trade training "
                "contract; annual accounts and sub-lot gradients require a fresh "
                f"training run: {checkpoint_path}. Model-weight transfer remains available."
            )
        schema_constraints = expected.get("compatibility_constraints", {}).get(
            f"schema_{actual_schema}",
            {},
        )
        if not bool(schema_constraints.get("amp_feature_cache_disabled", True)):
            raise RuntimeError(
                f"Schema {actual_schema} checkpoint cannot safely resume with "
                "cache_train_features_in_amp_dtype=true because that immutable "
                f"feature-storage precision was not fingerprinted: {checkpoint_path}. "
                "Start a fresh training run."
            )
        if not bool(schema_constraints.get("execution_mode_is_naive", True)):
            raise RuntimeError(
                f"Schema {actual_schema} checkpoint predates trading.execution_mode "
                "and therefore can resume only under execution_mode=naive: "
                f"{checkpoint_path}. Load model weights for inference or start "
                "a fresh Taiwan-execution training run."
            )
    expected_for_validation: Mapping[str, Any] = expected
    legacy_expected: Mapping[str, Any] = {}
    if actual_schema < 2:
        schema_1_constraints = expected.get("compatibility_constraints", {}).get(
            "schema_1",
            {},
        )
        if normalized_scope in {"resume", "artifact"} and not bool(
            schema_1_constraints.get("force_exit_mask_is_empty", True)
        ):
            raise RuntimeError(
                "Schema 1 checkpoint cannot safely resume with a non-empty "
                f"force_exit_mask because that execution rule was not fingerprinted: {checkpoint_path}. "
                "Start a fresh training run so terminal exits are part of the checkpoint contract."
            )
        legacy_expected = expected.get("legacy_fingerprints", expected)
        legacy_settings_candidates = set(
            expected.get(
                "legacy_settings_compatibility_fingerprints",
                [legacy_expected.get("settings_fingerprint")],
            )
        )
        mismatches = []
        if actual.get("data_fingerprint") != legacy_expected.get("data_fingerprint"):
            mismatches.append("data_fingerprint")
        if actual.get("settings_fingerprint") not in legacy_settings_candidates:
            mismatches.append("settings_fingerprint")
    else:
        actual_fingerprints = actual.get("fingerprints", {})
        if not isinstance(actual_fingerprints, Mapping):
            raise RuntimeError(
                "Checkpoint manifest fingerprints must be a mapping: "
                f"{checkpoint_path}."
            )
        if actual_schema == 2:
            schema_2_constraints = expected.get("compatibility_constraints", {}).get(
                "schema_2", {}
            )
            if normalized_scope in {"resume", "artifact"} and not bool(
                schema_2_constraints.get("force_exit_mask_is_empty", True)
            ):
                raise RuntimeError(
                    "Schema 2 checkpoint cannot safely resume with a non-empty "
                    f"force_exit_mask because that execution rule was not fingerprinted: {checkpoint_path}. "
                    "Start a fresh training run so terminal exits are part of the checkpoint contract."
                )
            compatibility = expected.get("compatibility_fingerprints", {})
            expected_fingerprints = compatibility.get(
                "schema_2",
                expected.get("fingerprints", {}),
            )
            for key in (
                "schema_2_lr_interval_step",
                "schema_2_lr_interval_batch",
            ):
                candidate = compatibility.get(key, {})
                if actual_fingerprints.get("training") == candidate.get("training"):
                    expected_fingerprints = dict(expected_fingerprints)
                    expected_fingerprints["training"] = candidate["training"]
                    break
        elif actual_schema == 3:
            compatibility = expected.get("compatibility_fingerprints", {})
            schema_3_fingerprints = compatibility.get(
                "schema_3",
                expected.get("fingerprints", {}),
            )
            schema_3_without_force_exit = compatibility.get(
                "schema_3_without_force_exit",
                schema_3_fingerprints,
            )
            expected_fingerprints = dict(schema_3_fingerprints)
            if actual_fingerprints.get("data") == schema_3_without_force_exit.get(
                "data"
            ):
                constraints = expected.get("compatibility_constraints", {}).get(
                    "schema_3_without_force_exit",
                    {},
                )
                if normalized_scope in {"resume", "artifact"} and not bool(
                    constraints.get("force_exit_mask_is_empty", True)
                ):
                    raise RuntimeError(
                        "Schema 3 checkpoint without a force_exit_mask fingerprint "
                        "cannot safely resume with non-empty terminal-exit events: "
                        f"{checkpoint_path}. Start a fresh training run."
                    )
                expected_fingerprints["data"] = schema_3_without_force_exit["data"]
            # The removed lr_scheduler_interval never affected runtime cadence.
            # Accept every spelling emitted by schema 3 while keeping all other
            # historical training fields exact.
            for key in (
                "schema_3_lr_interval_step",
                "schema_3_lr_interval_batch",
            ):
                candidate = compatibility.get(key, {})
                if actual_fingerprints.get("training") == candidate.get("training"):
                    expected_fingerprints["training"] = candidate["training"]
                    break
        else:
            expected_fingerprints = dict(expected.get("fingerprints", {}))
            compatibility = expected.get("compatibility_fingerprints", {})
            pre_context = compatibility.get(
                "schema_4_pre_lookback_context",
                {},
            )
            if "walk_forward" in pre_context and actual_fingerprints.get("walk_forward") == pre_context.get(
                "walk_forward"
            ):
                expected_fingerprints = dict(expected_fingerprints)
                expected_fingerprints["walk_forward"] = pre_context["walk_forward"]
            for layer, compatibility_key in (
                ("data", "schema_4_pre_external_feature_source"),
                ("data_schema", "schema_4_pre_external_feature_source"),
                ("model", "schema_4_pre_projection_l1_active_count_scale"),
                ("model", "schema_4_with_inactive_futures_fields"),
                ("training", "schema_4_with_inactive_flat_cash_guard"),
                ("model", "schema_4_with_inactive_causal_feature_fields"),
                ("data", "schema_4_pre_minute_tape_fingerprint"),
                (
                    "data",
                    "schema_4_pre_external_and_minute_tape_fingerprint",
                ),
            ):
                candidate = compatibility.get(compatibility_key, {})
                if layer in candidate and actual_fingerprints.get(layer) == candidate.get(layer):
                    expected_fingerprints[layer] = candidate[layer]
            if normalized_scope in {"model", "inference"}:
                candidate = compatibility.get("schema_4_sparse_forward_inference_only", {})
                if actual_fingerprints.get("model") == candidate.get("model"):
                    expected_fingerprints["model"] = candidate["model"]
            source_extensions = compatibility.get(
                "schema_4_physical_source_domain_extensions", ()
            )
            if not isinstance(source_extensions, (list, tuple)):
                raise RuntimeError(
                    "Checkpoint physical-source compatibility candidates must be a sequence"
                )
            for candidate in source_extensions:
                if (
                    isinstance(candidate, Mapping)
                    and "data" in candidate
                    and actual_fingerprints.get("data") == candidate.get("data")
                ):
                    # This candidate is emitted only by the current receipt-
                    # bound source builder for a predecessor whose previously
                    # undefined held-right branch failed before an optimizer
                    # step. Every other semantic layer remains exact.
                    expected_fingerprints["data"] = candidate["data"]
                    break
        expected_for_validation = {"fingerprints": expected_fingerprints}
        mismatches = [
            name
            for name in scopes[normalized_scope]
            if actual_fingerprints.get(name) != expected_fingerprints.get(name)
        ]
    if mismatches:
        details = ", ".join(
            f"{name}: saved={actual.get('fingerprints', {}).get(name, actual.get(name))} "
            f"current={legacy_expected.get(name) if actual_schema < 2 else expected_for_validation.get('fingerprints', {}).get(name)}"
            for name in mismatches
        )
        raise RuntimeError(
            f"Checkpoint semantic fingerprint mismatch ({details}): {checkpoint_path}. "
            "Use a matching config/data schema or start a fresh output directory."
        )


def _state_dict_symbol_count(state_dict: Mapping[str, Any]) -> int | None:
    for key, value in state_dict.items():
        if (
            str(key).endswith("symbol_position")
            and torch.is_tensor(value)
            and value.ndim == 4
        ):
            return int(value.size(2))
    return None


def _symbols_from_weight_table(path: Path) -> list[str]:
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        import pyarrow.parquet as pq

        columns = pq.read_schema(path).names
    elif suffix == ".csv":
        with path.open("r", encoding="utf-8", newline="") as handle:
            columns = next(csv.reader(handle))
    else:
        raise ValueError(
            f"Unsupported daily weight table format {path.suffix!r}: {path}"
        )
    return [str(column) for column in columns if str(column) != "date"]


def _weight_table_symbols(fold_dir: Path) -> tuple[list[str], Path] | tuple[None, None]:
    path = weight_table_path(fold_dir)
    if path is None:
        return None, None
    return _symbols_from_weight_table(path), path


def _subset_panel_symbols(
    panel: PanelData,
    symbols: Sequence[str],
    *,
    allow_missing_masked: bool = False,
) -> PanelData:
    index_by_symbol = {str(symbol): idx for idx, symbol in enumerate(panel.symbols)}
    missing = [str(symbol) for symbol in symbols if str(symbol) not in index_by_symbol]
    if missing and not allow_missing_masked:
        preview = ", ".join(missing[:10])
        raise ValueError(
            f"Cannot align panel to checkpoint universe; {len(missing)} trained symbols are missing "
            f"from the current panel: {preview}"
        )
    if missing:
        print(
            f"[inference] restoring {len(missing)} checkpoint-only symbols "
            "as permanently masked slots"
        )
    indices = np.asarray(
        [index_by_symbol.get(str(symbol), -1) for symbol in symbols],
        dtype=np.int64,
    )
    present = indices >= 0
    shape_2d = (panel.num_dates, len(symbols))
    carry_source = panel.day_trade_carry_source
    if carry_source is not None:
        if tuple(carry_source.universe) != tuple(panel.symbols):
            raise ValueError("physical source universe differs from the panel before projection")
        calendar = np.asarray(panel.dates, dtype="datetime64[D]").astype(np.int64) + 719163
        if not np.array_equal(np.asarray(carry_source.session_days), calendar):
            raise ValueError("physical source calendar differs from the panel before projection")
        carry_source = carry_source.project_universe(tuple(str(symbol) for symbol in symbols))

    def aligned_execution_tape(values: np.ndarray | None) -> np.ndarray | None:
        if values is None:
            return None
        if values.ndim not in {3, 4} or values.shape[:2] != panel.features.shape[:2]:
            raise ValueError("minute execution tape differs from the panel universe")
        out = np.zeros((*shape_2d, *values.shape[2:]), dtype=values.dtype)
        out[:, present] = values[:, indices[present]]
        return out

    def aligned_3d(values: np.ndarray, fill: int | float | bool) -> np.ndarray:
        out = np.full((*shape_2d, values.shape[2]), fill, dtype=values.dtype)
        out[:, present, :] = values[:, indices[present], :]
        return out

    def aligned_2d(
        values: np.ndarray | None,
        fill: int | float | bool,
    ) -> np.ndarray | None:
        if values is None:
            return None
        out = np.full(shape_2d, fill, dtype=values.dtype)
        out[:, present] = values[:, indices[present]]
        return out

    return PanelData(
        dates=panel.dates,
        symbols=[str(symbol) for symbol in symbols],
        feature_names=list(panel.feature_names),
        features=aligned_3d(panel.features, 0.0),
        returns_1d=aligned_2d(panel.returns_1d, 0.0),
        tradable_mask=aligned_2d(panel.tradable_mask, False),
        alive_mask=aligned_2d(panel.alive_mask, False),
        benchmark_returns=panel.benchmark_returns,
        close_prices=aligned_2d(panel.close_prices, np.nan),
        overnight_1325_available=aligned_2d(panel.overnight_1325_available, False),
        overnight_1325_source=panel.overnight_1325_source,
        overnight_1325_close_fallback_mask=aligned_2d(panel.overnight_1325_close_fallback_mask, False),
        overnight_decision_prices=aligned_2d(panel.overnight_decision_prices, np.nan),
        can_buy_mask=aligned_2d(panel.can_buy_mask, False),
        can_sell_mask=aligned_2d(panel.can_sell_mask, False),
        can_short_open_mask=aligned_2d(panel.can_short_open_mask, False),
        can_short_open_open_mask=aligned_2d(panel.can_short_open_open_mask, False),
        force_short_cover_mask=aligned_2d(panel.force_short_cover_mask, False),
        force_exit_mask=aligned_2d(panel.force_exit_mask, False),
        daily_volumes=aligned_2d(panel.daily_volumes, 0.0),
        open_prices=aligned_2d(panel.open_prices, np.nan),
        intraday_returns=aligned_2d(panel.intraday_returns, 0.0),
        day_trade_eligible_mask=aligned_2d(panel.day_trade_eligible_mask, False),
        day_trade_can_short_open_mask=aligned_2d(
            panel.day_trade_can_short_open_mask, False
        ),
        day_trade_can_buy_open_mask=aligned_2d(
            panel.day_trade_can_buy_open_mask, False
        ),
        day_trade_can_sell_open_mask=aligned_2d(
            panel.day_trade_can_sell_open_mask, False
        ),
        raw_close_returns_1d=aligned_2d(panel.raw_close_returns_1d, 0.0),
        corporate_action_avoidance_mask=aligned_2d(
            panel.corporate_action_avoidance_mask, False
        ),
        unresolved_corporate_action_mask=aligned_2d(
            panel.unresolved_corporate_action_mask, False
        ),
        cash_dividend_yield=aligned_2d(panel.cash_dividend_yield, 0.0),
        cash_dividend_payment_delay_sessions=aligned_2d(
            panel.cash_dividend_payment_delay_sessions, 0
        ),
        short_capacity_shares=aligned_2d(panel.short_capacity_shares, 0),
        short_margin_rate=aligned_2d(panel.short_margin_rate, np.nan),
        day_trade_minute_execution=aligned_execution_tape(panel.day_trade_minute_execution),
        day_trade_carry_source=carry_source,
        content_fingerprints=None,
        index_futures_day_session=panel.index_futures_day_session,
        index_futures_reference_product=panel.index_futures_reference_product,
        index_options_monthly_day_session=panel.index_options_monthly_day_session,
        index_options_weekly_day_session=panel.index_options_weekly_day_session,
        index_options_chain_day_session=panel.index_options_chain_day_session,
        index_derivatives_day_candidates=panel.index_derivatives_day_candidates,
        index_derivatives_candidate_features=panel.index_derivatives_candidate_features,
        index_derivatives_candidate_mask=panel.index_derivatives_candidate_mask,
        index_derivatives_simple_returns=panel.index_derivatives_simple_returns,
    )


def _align_panel_to_state_dict_universe(
    panel: PanelData,
    fold_dir: Path,
    state_dict: Mapping[str, Any],
    *,
    checkpoint_symbols: Sequence[str] | None = None,
    context: str = "inference",
    allow_missing_masked: bool = False,
) -> PanelData:
    if checkpoint_symbols is not None:
        trained_symbols = [str(symbol) for symbol in checkpoint_symbols]
        if len(trained_symbols) != len(set(trained_symbols)):
            raise ValueError("checkpoint manifest symbol universe contains duplicates")
        if trained_symbols == list(panel.symbols):
            return panel
        print(
            f"[{context}] aligning panel to checkpoint manifest universe: "
            f"current={panel.num_symbols}, checkpoint={len(trained_symbols)}"
        )
        return _subset_panel_symbols(
            panel,
            trained_symbols,
            allow_missing_masked=allow_missing_masked,
        )

    expected_symbols = _state_dict_symbol_count(state_dict)
    if expected_symbols is None:
        return panel

    trained_symbols, weights_path = _weight_table_symbols(fold_dir)
    if trained_symbols is None:
        if int(panel.num_symbols) != int(expected_symbols):
            raise ValueError(
                f"Checkpoint expects {expected_symbols} symbols but current panel has {panel.num_symbols}; "
                f"cannot align because daily_weights table is missing in {fold_dir}."
            )
        return panel

    # ``symbol_position`` can be a configured positional-capacity tensor rather
    # than a one-row-per-security universe manifest.  This is the case when a
    # full panel is trained/evaluated with symbol indices mapped into a bounded
    # position table.  The emitted weight table is the authoritative ordered
    # universe whenever it exists, so do not reject it merely because its width
    # differs from the positional capacity stored in the checkpoint.
    if list(trained_symbols) == list(panel.symbols):
        return panel

    trained_set = set(trained_symbols)
    extras = [str(symbol) for symbol in panel.symbols if str(symbol) not in trained_set]
    authoritative_symbols = len(trained_symbols)
    if int(panel.num_symbols) != authoritative_symbols or extras:
        preview = ", ".join(extras[:10])
        print(
            f"[{context}] aligning panel symbols to checkpoint universe from {weights_path}: "
            f"current={panel.num_symbols}, checkpoint={authoritative_symbols}, "
            f"removed={len(extras)}, positional_capacity={expected_symbols}"
            + (f" ({preview})" if preview else "")
        )
    else:
        print(
            f"[{context}] reordering panel symbols to match checkpoint universe from {weights_path}"
        )
    return _subset_panel_symbols(
        panel,
        trained_symbols,
        allow_missing_masked=allow_missing_masked,
    )


def _normalize_train_symbol_compaction(value: object) -> str:
    normalized = str(value).strip().lower().replace("-", "_")
    if normalized in {"", "0", "false", "no", "off", "none", "disabled"}:
        return "none"
    if normalized in {"1", "true", "yes", "on", "train_union", "union", "active_union"}:
        return "train_union"
    raise ValueError("training.train_symbol_compaction must be 'none' or 'train_union'")


def _normalize_train_symbol_compaction_bucket_size(value: object) -> int:
    if value is None:
        return 0
    bucket_size = int(value)
    if bucket_size < 0:
        raise ValueError("training.train_symbol_compaction_bucket_size must be >= 0")
    return bucket_size


def _training_loss_portfolio_activation(config: ExperimentConfig) -> str:
    activation = (
        str(getattr(config.training, "loss_portfolio_activation", "auto"))
        .strip()
        .lower()
        .replace("-", "_")
    )
    if activation in {"", "auto", "trading", "same", "same_as_trading"}:
        return str(config.trading.portfolio_activation)
    return activation


def _training_loss_min_trade_weight(config: ExperimentConfig) -> float:
    configured = getattr(config.training, "loss_min_trade_weight", None)
    if configured is None:
        return max(0.0, float(config.trading.min_trade_weight))
    return max(0.0, float(configured))


def build_checkpoint_manifest(
    panel: PanelData,
    config: ExperimentConfig,
    *,
    include_data_content: bool = True,
) -> dict[str, Any]:
    """Build the canonical semantic manifest persisted with checkpoints."""
    return _checkpoint_manifest(
        panel, config, include_data_content=include_data_content
    )


def build_inference_checkpoint_manifest(
    panel: PanelData,
    config: ExperimentConfig,
    *,
    checkpoint: Mapping[str, Any],
) -> dict[str, Any]:
    """Recompute current model-scope semantics; retain the full legacy oracle.

    This is an expected-validation manifest, never a persisted checkpoint or a
    training-resume manifest. Runtime/environment-dependent model fields are
    rebuilt on every request, just as in the complete builder.
    """
    actual = checkpoint.get("experiment_manifest")
    try:
        schema = int(actual.get("schema_version", 1)) if isinstance(actual, Mapping) else None
    except (TypeError, ValueError):
        schema = None
    return _checkpoint_manifest(
        panel,
        config,
        include_data_content=False,
        _model_scope_only=schema == 4,
    )


def validate_checkpoint_manifest(
    checkpoint: Mapping[str, Any],
    expected: Mapping[str, Any],
    *,
    checkpoint_path: Path,
    scope: str = "resume",
    expected_fold: WalkForwardFold | None = None,
    expected_train_years: Sequence[int] | None = None,
) -> None:
    """Validate a saved manifest under resume, artifact, or model scope."""
    _validate_checkpoint_manifest(
        checkpoint,
        expected,
        checkpoint_path=checkpoint_path,
        scope=scope,
        expected_fold=expected_fold,
        expected_train_years=expected_train_years,
    )


def align_panel_to_checkpoint_universe(
    panel: PanelData,
    fold_dir: Path,
    state_dict: Mapping[str, Any],
    *,
    checkpoint_symbols: Sequence[str] | None = None,
    context: str = "inference",
    allow_missing_masked: bool = False,
) -> PanelData:
    """Restore the exact ordered universe expected by a checkpoint."""
    return _align_panel_to_state_dict_universe(
        panel,
        fold_dir,
        state_dict,
        checkpoint_symbols=checkpoint_symbols,
        context=context,
        allow_missing_masked=allow_missing_masked,
    )


def subset_panel_symbols(
    panel: PanelData,
    symbols: Sequence[str],
    *,
    allow_missing_masked: bool = False,
) -> PanelData:
    """Project every symbol-indexed panel array through one ordered mapping."""
    return _subset_panel_symbols(
        panel, symbols, allow_missing_masked=allow_missing_masked
    )


def state_dict_symbol_count(state_dict: Mapping[str, Any]) -> int | None:
    return _state_dict_symbol_count(state_dict)


def weight_table_symbols(path: Path) -> list[str]:
    """Read the ordered symbol schema from a daily-weight artifact."""

    return _symbols_from_weight_table(path)


def weight_table_path(fold_dir: Path) -> Path | None:
    """Resolve the canonical daily-weight artifact for a fold."""

    for candidate in (
        fold_dir / "daily_weights.parquet",
        fold_dir / "daily_weights.csv",
    ):
        if candidate.is_file():
            return candidate
    return None


def checkpoint_manifest_symbols(
    checkpoint: Mapping[str, Any],
) -> list[str] | None:
    """Return the checkpoint's authoritative ordered symbol universe.

    Schema-aware validation happens separately, but alignment must occur before
    model validation can compare the current manifest. Fail closed when the
    saved model and data contracts disagree instead of guessing from a weight
    table or positional-capacity tensor.
    """

    manifest = checkpoint.get("experiment_manifest")
    if not isinstance(manifest, Mapping):
        return None
    contracts = manifest.get("contracts")
    if not isinstance(contracts, Mapping):
        return None

    candidates: list[tuple[str, list[str]]] = []
    for contract_name in ("model", "data"):
        contract = contracts.get(contract_name)
        if not isinstance(contract, Mapping) or "symbols" not in contract:
            continue
        raw_symbols = contract.get("symbols")
        if not isinstance(raw_symbols, Sequence) or isinstance(
            raw_symbols, (str, bytes, bytearray)
        ):
            raise ValueError(
                f"checkpoint manifest {contract_name}.symbols must be a sequence"
            )
        symbols = [str(symbol) for symbol in raw_symbols]
        if len(symbols) != len(set(symbols)):
            raise ValueError(
                f"checkpoint manifest {contract_name}.symbols contains duplicates"
            )
        candidates.append((contract_name, symbols))

    if not candidates:
        return None
    authoritative_name, authoritative = candidates[0]
    for contract_name, symbols in candidates[1:]:
        if symbols != authoritative:
            raise ValueError(
                "checkpoint manifest ordered symbol universes disagree: "
                f"{authoritative_name} != {contract_name}"
            )
    return authoritative


__all__ = [
    "align_panel_to_checkpoint_universe",
    "build_checkpoint_manifest",
    "checkpoint_manifest_symbols",
    "state_dict_symbol_count",
    "subset_panel_symbols",
    "validate_checkpoint_manifest",
    "weight_table_path",
    "weight_table_symbols",
]
