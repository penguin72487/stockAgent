from __future__ import annotations

from collections.abc import Sequence
import fnmatch

import torch
from torch import nn

from stockagent.config import ExperimentConfig
from stockagent.models.bottleneck_portfolio_autoencoder import BottleneckPortfolioAutoencoder
from stockagent.models.cross_sectional_temporal_portfolio_model import CrossSectionalTemporalPortfolioModel
from stockagent.models.cross_sectional_index_futures import (
    CrossSectionalIndexFuturesModel,
)
from stockagent.models.cross_sectional_all_futures import (
    CrossSectionalAllFuturesModel,
)
from stockagent.models.cross_sectional_index_derivatives_day import (
    CrossSectionalIndexDerivativesDayModel,
)
from stockagent.models.efficient_tcn_tabular_set_portfolio import EfficientTCNTabularSetPortfolioModel
from stockagent.models.ft_transformer import CrossSectionalFTTransformer
from stockagent.models.financial_transformer import FinancialTransformerModel
from stockagent.models.executable_portfolio_transformer import (
    ExecutablePortfolioTransformerModel,
)
from stockagent.models.gradient_boosted_portfolio_transformer import GradientBoostedPortfolioTransformer
from stockagent.models.latent_factor_market_token_portfolio import LatentFactorMarketTokenPortfolioModel
from stockagent.models.low_rank_market_transformer_portfolio import LowRankMarketTransformerPortfolioModel
from stockagent.models.mlp import CrossSectionalMLP
from stockagent.models.multi_stock_tcn import CrossSectionalMultiStockTCN
from stockagent.models.tabular_resnet import CrossSectionalTabularResNet
from stockagent.models.tcn_hybrid_tabular_resnet import CrossSectionalTCNHybridTabularResNet
from stockagent.models.temporal_tabular_resnet import CrossSectionalTemporalTabularResNet
from stockagent.models.transformer_base_portfolio import TransformerBasePortfolioModel
from stockagent.models.tree_models import CrossSectionalLightGBM, CrossSectionalXGBoost


def _normalized_model_name(model_name: str) -> str:
    return model_name.strip().lower().replace("-", "_")


def _feature_indices_from_patterns(
    feature_names: Sequence[str] | None,
    patterns: Sequence[str] | None,
) -> list[int]:
    if not feature_names or not patterns:
        return []
    selected: list[int] = []
    seen: set[int] = set()
    names = [str(name) for name in feature_names]
    for raw_pattern in patterns:
        pattern = str(raw_pattern).strip()
        if not pattern:
            continue
        if any(char in pattern for char in "*?[]"):
            matches = [idx for idx, name in enumerate(names) if fnmatch.fnmatchcase(name, pattern)]
        else:
            matches = [idx for idx, name in enumerate(names) if name == pattern]
        for idx in matches:
            if idx not in seen:
                selected.append(idx)
                seen.add(idx)
    return selected


_EFFICIENT_TCN_TABULAR_SET_NAMES = {
    "efficient_tcn_tabular_set_portfolio",
    "efficient_tcn_tabular_set_portfolio_model",
    "efficient_portfolio",
    "lite_isab_portfolio",
}

_BOTTLENECK_PORTFOLIO_AUTOENCODER_NAMES = {
    "bottleneck_portfolio_autoencoder",
    "bottleneck_autoencoder",
    "portfolio_autoencoder",
    "bpae",
}

_LATENT_FACTOR_MARKET_TOKEN_NAMES = {
    "latent_factor_market_token_portfolio",
    "latent_factor_market_token_portfolio_model",
    "latent_factor_market_token",
    "lfmt_portfolio",
    "latent_market_token_portfolio",
}

_LOW_RANK_MARKET_TRANSFORMER_NAMES = {
    "low_rank_market_transformer_portfolio",
    "low_rank_market_transformer_portfolio_model",
    "temporal_latent_factor_market_transformer_portfolio",
    "factorized_market_transformer_portfolio",
    "market_transformer_portfolio",
    "lrmt_portfolio",
}

_TRANSFORMER_BASE_PORTFOLIO_NAMES = {
    "transformer_base_portfolio",
    "transformer_base_portfolio_model",
    "flash_transformer_portfolio",
    "scalable_transformer_portfolio",
    "multi_axis_transformer_portfolio",
    "tbp",
}

_CROSS_SECTIONAL_INDEX_FUTURES_NAMES = {
    "cross_sectional_index_futures",
    "cross_sectional_index_futures_model",
    "tw_index_futures",
}

_CROSS_SECTIONAL_ALL_FUTURES_NAMES = {
    "cross_sectional_all_futures",
    "cross_sectional_all_futures_model",
    "tw_stock_context_futures_portfolio",
}

_CROSS_SECTIONAL_INDEX_DERIVATIVES_DAY_NAMES = {
    "cross_sectional_index_derivatives_day",
    "cross_sectional_index_derivatives_day_model",
    "tw_index_derivatives_day",
}

_FINANCIAL_TRANSFORMER_NAMES = {
    "financial_transformer",
    "financial_transformer_model",
    "financial_token_transformer",
    "financial_tokenized_transformer",
}

_EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES = {
    "executable_portfolio_transformer",
    "executable_portfolio_transformer_model",
    "execution_aware_portfolio_transformer",
}

_GRADIENT_BOOSTED_PORTFOLIO_TRANSFORMER_NAMES = {
    "gradient_boosted_portfolio_transformer",
    "gradient_boosted_portfolio_transformer_model",
    "gradient_boosted_transformer_portfolio",
    "boosted_portfolio_transformer",
    "boosted_transformer_portfolio",
    "gbpt",
}


def model_hidden_dim_hint(config: ExperimentConfig) -> int:
    """Return a representative hidden width for VRAM/sample-size estimation."""
    model_name = _normalized_model_name(config.training.model_name)
    if model_name in {"mlp", "cross_sectional_mlp"}:
        return int(config.training.mlp.hidden_dim)
    if model_name in {"ft_transformer", "ft", "transformer"}:
        return int(config.training.ft_transformer.ffn_dim)
    if model_name in {"tabular_resnet", "tabresnet", "resnet"}:
        return int(config.training.tabular_resnet.hidden_dim)
    if model_name in {"multi_stock_tcn", "simple_multi_stock_tcn", "mean_pool_tcn"}:
        return int(config.training.multi_stock_tcn.embedding_dim)
    if model_name in _EFFICIENT_TCN_TABULAR_SET_NAMES:
        return int(config.training.efficient_tcn_tabular_set_portfolio.model_dim)
    if model_name in _LATENT_FACTOR_MARKET_TOKEN_NAMES:
        return int(config.training.latent_factor_market_token_portfolio.stock_embedding_dim)
    if model_name in _LOW_RANK_MARKET_TRANSFORMER_NAMES:
        return int(config.training.low_rank_market_transformer_portfolio.stock_embedding_dim)
    if model_name in (
        _TRANSFORMER_BASE_PORTFOLIO_NAMES
        | _CROSS_SECTIONAL_INDEX_FUTURES_NAMES
        | _CROSS_SECTIONAL_ALL_FUTURES_NAMES
    ):
        return int(config.training.transformer_base_portfolio.d_model)
    if model_name in (
        _FINANCIAL_TRANSFORMER_NAMES
        | _EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES
        | _CROSS_SECTIONAL_INDEX_DERIVATIVES_DAY_NAMES
    ):
        model_config = (
            config.training.executable_portfolio_transformer
            if model_name in _EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES
            else config.training.financial_transformer
        )
        return int(model_config.d_model)
    if model_name in _GRADIENT_BOOSTED_PORTFOLIO_TRANSFORMER_NAMES:
        return int(config.training.gradient_boosted_portfolio_transformer.d_model)
    if model_name in _BOTTLENECK_PORTFOLIO_AUTOENCODER_NAMES:
        return int(config.training.bottleneck_portfolio_autoencoder.d_model)
    if model_name in {"tcn_hybrid_tabular_resnet", "tcn_hybrid", "tcn_tabresnet"}:
        return int(config.training.tcn_hybrid_tabular_resnet.embedding_dim)
    if model_name in {"cross_sectional_temporal_portfolio_model", "portfolio_multitask", "cstpm"}:
        cstpm_cfg = config.training.cross_sectional_temporal_portfolio_model
        return int(cstpm_cfg.d_model)
    if model_name in {"temporal_tabular_resnet", "temporal_resnet", "temporal_tabresnet"}:
        return int(config.training.temporal_tabular_resnet.hidden_dim)
    if model_name == "classical":
        return 128
    if model_name in {"lightgbm", "lgbm"}:
        return 128
    if model_name in {"xgboost", "xgb"}:
        return 128
    raise ValueError(f"Unsupported model_name='{config.training.model_name}'")


def build_model(
    *,
    config: ExperimentConfig,
    lookback: int,
    num_features: int,
    num_symbols: int,
    feature_names: Sequence[str] | None = None,
    daily_context_feature_names: Sequence[str] | None = None,
    temporal_basis_overrides: dict[str, torch.Tensor] | None = None,
) -> nn.Module:
    model_name = _normalized_model_name(config.training.model_name)
    financial=getattr(config.training,"financial_transformer",None)
    margin_path = getattr(financial,"futures_margin_price_manifest_path",None)
    adaptive_path = getattr(financial, "adaptive_market_manifest_path", None)
    if adaptive_path:
        from stockagent.data.adaptive_market import ADDRESS, GAP
        from stockagent.models.adaptive_market import AdaptiveMarketPolicy
        futures = config.trading.execution_mode == "tw_stock_context_futures_portfolio"
        required = [ADDRESS + "_hi", ADDRESS + "_lo"]
        if not futures and config.data.day_trade_open_feature:
            required.append(GAP)
        if list(feature_names or []) != required or num_features != len(required):
            raise ValueError("adaptive policy requires unmodified source addresses")
        return AdaptiveMarketPolicy(adaptive_path, financial.adaptive_market_manifest_sha256,
                                    num_symbols, financial.d_model, futures=futures)
    if model_name in {"financial_transformer","financial_transformer_model"} and (margin_path or getattr(financial,"futures_one_lot_manifest_path",None)):
        from stockagent.data.futures_one_lot_value import CALENDAR_FEATURE
        from stockagent.models.futures_one_lot_value import FuturesOneLotValuePolicy
        if feature_names is not None and list(feature_names)!=[CALENDAR_FEATURE]:
            raise ValueError("the native futures policy requires its contract observation panel")
        if margin_path:
            from stockagent.models.futures_margin_price import FuturesMarginPricePolicy
            return FuturesMarginPricePolicy(margin_path,financial.futures_margin_price_manifest_sha256,
                                            config.data.tw_futures_portfolio_slot_count)
        return FuturesOneLotValuePolicy(financial.d_model,financial.futures_one_lot_manifest_path,
                                        financial.futures_one_lot_manifest_sha256,config.data.tw_futures_portfolio_slot_count)

    if model_name in {"mlp", "cross_sectional_mlp"}:
        mlp_cfg = config.training.mlp
        return CrossSectionalMLP(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            hidden_dim=mlp_cfg.hidden_dim,
            dropout=mlp_cfg.dropout,
            embedding_dim=mlp_cfg.embedding_dim,
            hidden_layers=mlp_cfg.hidden_layers,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
        )

    if model_name in {"ft_transformer", "ft", "transformer"}:
        ft_cfg = config.training.ft_transformer
        return CrossSectionalFTTransformer(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            d_token=ft_cfg.d_token,
            n_heads=ft_cfg.n_heads,
            n_layers=ft_cfg.n_layers,
            ffn_dim=ft_cfg.ffn_dim,
            dropout=ft_cfg.dropout,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            use_cls_token=ft_cfg.use_cls_token,
        )

    if model_name in {"tabular_resnet", "tabresnet", "resnet"}:
        tab_cfg = config.training.tabular_resnet
        return CrossSectionalTabularResNet(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            embedding_dim=tab_cfg.embedding_dim,
            hidden_dim=tab_cfg.hidden_dim,
            n_blocks=tab_cfg.n_blocks,
            dropout=tab_cfg.dropout,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in {"multi_stock_tcn", "simple_multi_stock_tcn", "mean_pool_tcn"}:
        tcn_cfg = config.training.multi_stock_tcn
        return CrossSectionalMultiStockTCN(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            hidden_channels=tcn_cfg.hidden_channels,
            embedding_dim=tcn_cfg.embedding_dim,
            tcn_blocks=tcn_cfg.tcn_blocks,
            tcn_kernel_size=tcn_cfg.tcn_kernel_size,
            head_hidden_dim=tcn_cfg.head_hidden_dim,
            head_layers=tcn_cfg.head_layers,
            dropout=tcn_cfg.dropout,
            tcn_conv_mode=tcn_cfg.tcn_conv_mode,
            conv_layers_per_block=tcn_cfg.conv_layers_per_block,
            norm_type=tcn_cfg.norm_type,
            sanitize_inputs=tcn_cfg.sanitize_inputs,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in _EFFICIENT_TCN_TABULAR_SET_NAMES:
        efficient_cfg = config.training.efficient_tcn_tabular_set_portfolio
        portfolio_mode = str(efficient_cfg.portfolio_mode).strip().lower().replace("-", "_")
        if portfolio_mode in {"", "auto"}:
            portfolio_mode = "long_only" if config.trading.long_only else "long_short"
        return EfficientTCNTabularSetPortfolioModel(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            temporal_enabled=efficient_cfg.temporal_enabled,
            temporal_dim=efficient_cfg.temporal_dim,
            temporal_hidden_channels=efficient_cfg.temporal_hidden_channels,
            temporal_dilations=efficient_cfg.temporal_dilations,
            temporal_kernel_size=efficient_cfg.temporal_kernel_size,
            tabular_dim=efficient_cfg.tabular_dim,
            tabular_hidden_dim=efficient_cfg.tabular_hidden_dim,
            tabular_blocks=efficient_cfg.tabular_blocks,
            model_dim=efficient_cfg.model_dim,
            set_enabled=efficient_cfg.set_enabled,
            num_inducing_points=efficient_cfg.num_inducing_points,
            num_heads=efficient_cfg.num_heads,
            ffn_mult=efficient_cfg.ffn_mult,
            head_hidden_dim=efficient_cfg.head_hidden_dim,
            head_layers=efficient_cfg.head_layers,
            dropout=efficient_cfg.dropout,
            residual_scale=efficient_cfg.residual_scale,
            default_temperature=efficient_cfg.default_temperature,
            portfolio_mode=portfolio_mode,
            portfolio_activation=config.trading.portfolio_activation,
            return_aux=efficient_cfg.return_aux,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in _LATENT_FACTOR_MARKET_TOKEN_NAMES:
        lfmt_cfg = config.training.latent_factor_market_token_portfolio
        portfolio_mode = str(lfmt_cfg.portfolio_mode).strip().lower().replace("-", "_")
        if portfolio_mode in {"", "auto"}:
            portfolio_mode = "long_only" if config.trading.long_only else "long_short"
        return LatentFactorMarketTokenPortfolioModel(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            temporal_enabled=lfmt_cfg.temporal_enabled,
            temporal_dim=lfmt_cfg.temporal_dim,
            temporal_hidden_channels=lfmt_cfg.temporal_hidden_channels,
            temporal_dilations=lfmt_cfg.temporal_dilations,
            temporal_kernel_size=lfmt_cfg.temporal_kernel_size,
            tabular_dim=lfmt_cfg.tabular_dim,
            tabular_hidden_dim=lfmt_cfg.tabular_hidden_dim,
            tabular_blocks=lfmt_cfg.tabular_blocks,
            stock_embedding_dim=lfmt_cfg.stock_embedding_dim,
            num_latent_factors=lfmt_cfg.num_latent_factors,
            num_market_tokens=lfmt_cfg.num_market_tokens,
            num_heads=lfmt_cfg.num_heads,
            ffn_mult=lfmt_cfg.ffn_mult,
            head_hidden_dim=lfmt_cfg.head_hidden_dim,
            head_layers=lfmt_cfg.head_layers,
            dropout=lfmt_cfg.dropout,
            residual_scale=lfmt_cfg.residual_scale,
            default_temperature=lfmt_cfg.default_temperature,
            portfolio_mode=portfolio_mode,
            portfolio_activation=config.trading.portfolio_activation,
            return_aux=lfmt_cfg.return_aux,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in _LOW_RANK_MARKET_TRANSFORMER_NAMES:
        lrmt_cfg = config.training.low_rank_market_transformer_portfolio
        portfolio_mode = str(lrmt_cfg.portfolio_mode).strip().lower().replace("-", "_")
        if portfolio_mode in {"", "auto"}:
            portfolio_mode = "long_only" if config.trading.long_only else "long_short"
        return LowRankMarketTransformerPortfolioModel(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            feature_dim=lrmt_cfg.feature_dim,
            temporal_mixer=lrmt_cfg.temporal_mixer,
            temporal_layers=lrmt_cfg.temporal_layers,
            temporal_heads=lrmt_cfg.temporal_heads,
            temporal_ffn_dim=lrmt_cfg.temporal_ffn_dim,
            temporal_dropout=lrmt_cfg.temporal_dropout,
            temporal_pooling=lrmt_cfg.temporal_pooling,
            temporal_kernel_size=lrmt_cfg.temporal_kernel_size,
            temporal_dilations=lrmt_cfg.temporal_dilations,
            temporal_checkpoint=lrmt_cfg.temporal_checkpoint,
            stock_embedding_dim=lrmt_cfg.stock_embedding_dim,
            num_latent_factors=lrmt_cfg.num_latent_factors,
            num_market_tokens=lrmt_cfg.num_market_tokens,
            cross_heads=lrmt_cfg.cross_heads,
            cross_ffn_mult=lrmt_cfg.cross_ffn_mult,
            head_hidden_dim=lrmt_cfg.head_hidden_dim,
            head_layers=lrmt_cfg.head_layers,
            dropout=lrmt_cfg.dropout,
            default_temperature=lrmt_cfg.default_temperature,
            portfolio_mode=portfolio_mode,
            portfolio_activation=config.trading.portfolio_activation,
            return_aux=lrmt_cfg.return_aux,
            return_aux_details=lrmt_cfg.return_aux_details,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in (
        _TRANSFORMER_BASE_PORTFOLIO_NAMES
        | _CROSS_SECTIONAL_INDEX_FUTURES_NAMES
        | _CROSS_SECTIONAL_ALL_FUTURES_NAMES
    ):
        tbp_cfg = config.training.transformer_base_portfolio
        portfolio_mode = str(tbp_cfg.portfolio_mode).strip().lower().replace("-", "_")
        if portfolio_mode in {"", "auto"}:
            portfolio_mode = "long_only" if config.trading.long_only else "long_short"
        model_class = (
            CrossSectionalIndexFuturesModel
            if model_name in _CROSS_SECTIONAL_INDEX_FUTURES_NAMES
            else CrossSectionalAllFuturesModel
            if model_name in _CROSS_SECTIONAL_ALL_FUTURES_NAMES
            else TransformerBasePortfolioModel
        )
        futures_kwargs = (
            {
                "max_abs_exposure": (
                    config.trading.tw_index_futures_max_abs_exposure
                ),
                "futures_action_mode": tbp_cfg.futures_action_mode,
                "futures_exposure_activation": (
                    tbp_cfg.futures_exposure_activation
                ),
                "futures_allocation_logit_scale": (
                    tbp_cfg.futures_allocation_logit_scale
                ),
                "futures_allocation_temperature": (
                    tbp_cfg.futures_allocation_temperature
                ),
                "futures_require_joint_context": (
                    tbp_cfg.futures_require_joint_context
                ),
            }
            if model_name in _CROSS_SECTIONAL_INDEX_FUTURES_NAMES
            else {
                "futures_slot_count": config.data.tw_futures_portfolio_slot_count,
                "futures_denomination_aware_output": (
                    tbp_cfg.futures_denomination_aware_output
                ),
                "futures_denomination_hard_projection": (
                    tbp_cfg.futures_denomination_hard_projection
                ),
                "futures_current_open_feature": (
                    tbp_cfg.futures_current_open_feature
                ),
                "futures_feature_rms_normalization": (
                    tbp_cfg.futures_feature_rms_normalization
                ),
                "futures_denomination_reference_capital": (
                    config.trading.tw_futures_portfolio_integer_initial_capital
                ),
            }
            if model_name in _CROSS_SECTIONAL_ALL_FUTURES_NAMES
            else {}
        )
        return model_class(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            d_model=tbp_cfg.d_model,
            attention_mode=tbp_cfg.attention_mode,
            use_latent_factors=tbp_cfg.use_latent_factors,
            use_market_tokens=tbp_cfg.use_market_tokens,
            use_flash_attention=tbp_cfg.use_flash_attention,
            use_time_pos=tbp_cfg.use_time_pos,
            use_symbol_pos=tbp_cfg.use_symbol_pos,
            symbol_position_capacity=tbp_cfg.symbol_position_capacity,
            input_dropout=tbp_cfg.input_dropout,
            sanitize_inputs=tbp_cfg.sanitize_inputs,
            amp_native_position_add=tbp_cfg.amp_native_position_add,
            temporal_self_attention_fast_path=tbp_cfg.temporal_self_attention_fast_path,
            compiled_cross_attention_backend=tbp_cfg.compiled_cross_attention_backend,
            sdpa_batch_limit=tbp_cfg.sdpa_batch_limit,
            norm_type=tbp_cfg.norm_type,
            ffn_type=tbp_cfg.ffn_type,
            qk_norm=tbp_cfg.qk_norm,
            rope_temporal=tbp_cfg.rope_temporal,
            rope_base=tbp_cfg.rope_base,
            temporal_layers=tbp_cfg.temporal_layers,
            temporal_heads=tbp_cfg.temporal_heads,
            temporal_ffn_mult=tbp_cfg.temporal_ffn_mult,
            temporal_pooling=tbp_cfg.temporal_pooling,
            temporal_query_mode=tbp_cfg.temporal_query_mode,
            temporal_basis_families=tbp_cfg.temporal_basis_families,
            temporal_basis_disabled_families=(
                tbp_cfg.temporal_basis_disabled_families
            ),
            temporal_basis_components=tbp_cfg.temporal_basis_components,
            temporal_basis_components_by_family=(
                tbp_cfg.temporal_basis_components_by_family
            ),
            temporal_basis_novelty_threshold=(
                tbp_cfg.temporal_basis_novelty_threshold
            ),
            temporal_basis_input=tbp_cfg.temporal_basis_input,
            temporal_basis_overrides=temporal_basis_overrides,
            cross_layers=tbp_cfg.cross_layers,
            cross_heads=tbp_cfg.cross_heads,
            cross_ffn_mult=tbp_cfg.cross_ffn_mult,
            joint_layers=tbp_cfg.joint_layers,
            joint_heads=tbp_cfg.joint_heads,
            joint_ffn_mult=tbp_cfg.joint_ffn_mult,
            latent_layers=tbp_cfg.latent_layers,
            num_latent_factors=tbp_cfg.num_latent_factors,
            num_market_tokens=tbp_cfg.num_market_tokens,
            market_layers=tbp_cfg.market_layers,
            head_hidden_dim=tbp_cfg.head_hidden_dim,
            head_layers=tbp_cfg.head_layers,
            dropout=tbp_cfg.dropout,
            default_temperature=tbp_cfg.default_temperature,
            portfolio_mode=portfolio_mode,
            portfolio_activation=config.trading.portfolio_activation,
            portfolio_output_mode=tbp_cfg.portfolio_output_mode,
            center_long_short_logits=tbp_cfg.center_long_short_logits,
            projection_l1_scale_by_active_count=(
                tbp_cfg.projection_l1_scale_by_active_count
            ),
            max_full_tokens=tbp_cfg.max_full_tokens,
            checkpoint_blocks=tbp_cfg.checkpoint_blocks,
            return_aux=tbp_cfg.return_aux,
            return_aux_details=tbp_cfg.return_aux_details,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
            categorical_feature_indices=_feature_indices_from_patterns(
                feature_names,
                tbp_cfg.categorical_feature_names,
            ),
            categorical_embedding_dim=tbp_cfg.categorical_embedding_dim,
            categorical_embedding_cardinality=tbp_cfg.categorical_embedding_cardinality,
            execution_mode=getattr(config.trading, "execution_mode", "naive"),
            overnight_fixed_close_to_open=config.trading.tw_overnight_fixed_close_to_open,
            **futures_kwargs,
        )

    if model_name in (
        _FINANCIAL_TRANSFORMER_NAMES
        | _EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES
        | _CROSS_SECTIONAL_INDEX_DERIVATIVES_DAY_NAMES
    ):
        executable_policy = model_name in _EXECUTABLE_PORTFOLIO_TRANSFORMER_NAMES
        fin_cfg = (
            config.training.executable_portfolio_transformer
            if executable_policy
            else config.training.financial_transformer
        )
        portfolio_mode = str(fin_cfg.portfolio_mode).strip().lower().replace("-", "_")
        if portfolio_mode in {"", "auto"}:
            portfolio_mode = "long_only" if config.trading.long_only else "long_short"
        if model_name in _CROSS_SECTIONAL_INDEX_DERIVATIVES_DAY_NAMES:
            model_type = CrossSectionalIndexDerivativesDayModel
        elif executable_policy:
            model_type = ExecutablePortfolioTransformerModel
        elif config.trading.execution_mode == "tw_stock_context_futures_portfolio":
            from stockagent.models.financial_transformer_futures import (
                FinancialTransformerFuturesModel,
            )
            model_type = FinancialTransformerFuturesModel
        else:
            model_type = FinancialTransformerModel
        derivative_kwargs = (
            {
                "maximum_capital_fraction": getattr(
                    config.trading,
                    "tw_index_derivatives_day_maximum_capital_fraction",
                    0.98,
                ),
                "derivative_head_hidden_dim": fin_cfg.head_hidden_dim,
                "use_exposure_gate": getattr(
                    config.trading,
                    "tw_index_derivatives_day_use_exposure_gate",
                    False,
                ),
                "exposure_gate_init_logit": getattr(
                    config.trading,
                    "tw_index_derivatives_day_exposure_gate_init_logit",
                    -2.0,
                ),
                "option_maximum_capital_fraction": getattr(
                    config.trading,
                    "tw_index_derivatives_day_option_maximum_capital_fraction",
                    0.98,
                ),
                "allow_option_short": getattr(
                    config.trading,
                    "tw_index_derivatives_day_allow_option_short",
                    False,
                ),
            }
            if model_name in _CROSS_SECTIONAL_INDEX_DERIVATIVES_DAY_NAMES
            else {}
        )
        executable_kwargs = (
            {
                "use_execution_context_features": (
                    fin_cfg.use_execution_context_features
                ),
                "execution_context_hidden_dim": (
                    fin_cfg.execution_context_hidden_dim
                ),
                "execution_context_schema_version": (
                    fin_cfg.execution_context_schema_version
                ),
                "max_volume_participation": (
                    config.trading.max_volume_participation
                ),
                "volume_participation_equity": (
                    config.trading.volume_participation_equity
                ),
                "short_capacity_limit_enabled": (
                    config.trading.tw_short_capacity_limit_enabled
                ),
            }
            if executable_policy
            else {}
        )
        window_observation_pairs: list[tuple[int, int]] = []
        window_passthrough_indices: list[int] = []
        if fin_cfg.causal_feature_window_rms_normalization:
            if not feature_names or len(feature_names) != num_features:
                raise ValueError("window RMS requires the exact ordered feature names")
            ordered_names = [str(name) for name in feature_names]
            name_to_index = {name: index for index, name in enumerate(ordered_names)}
            if len(name_to_index) != len(ordered_names):
                raise ValueError("window RMS requires unique feature names")
            window_passthrough_indices = [
                index for index, name in enumerate(ordered_names)
                if name.endswith("__available")
            ]
            window_observation_pairs = [
                (index, name_to_index[f"{name}__available"])
                for index, name in enumerate(ordered_names)
                if f"{name}__available" in name_to_index
            ]
        if config.trading.execution_mode == "tw_stock_context_futures_portfolio":
            derivative_kwargs.update(
                futures_slot_count=config.data.tw_futures_portfolio_slot_count,
                futures_margin_budget_output=(
                    config.trading.tw_futures_portfolio_capital_basis == "initial_margin"
                ),
                futures_denomination_aware_output=fin_cfg.futures_denomination_aware_output,
                futures_denomination_hard_projection=fin_cfg.futures_denomination_hard_projection,
                futures_current_open_feature=fin_cfg.futures_current_open_feature,
                futures_feature_rms_normalization=fin_cfg.futures_feature_rms_normalization,
                futures_flat_action_initialization=fin_cfg.futures_flat_action_initialization,
                futures_notional_score_coordinates=fin_cfg.futures_notional_score_coordinates,
                futures_margin_amount_context=fin_cfg.futures_margin_amount_context,
                futures_causal_account_policy=fin_cfg.futures_causal_account_policy,
                futures_account_state_feedback=fin_cfg.futures_account_state_feedback,
                futures_net_notional_cap=fin_cfg.futures_net_notional_cap,
                futures_beta_notional_cap=fin_cfg.futures_beta_notional_cap,
                futures_residual_signal_context=fin_cfg.futures_residual_signal_context,
                futures_market_only_score_mode=fin_cfg.futures_market_only_score_mode,
                futures_market_gross_budget=fin_cfg.futures_market_gross_budget,
                futures_underlying_score=fin_cfg.futures_underlying_score,
                futures_issuer_route_path=fin_cfg.futures_issuer_route_path,
                futures_issuer_route_sha256=fin_cfg.futures_issuer_route_sha256,
                futures_horizon_manifest_path=fin_cfg.futures_horizon_manifest_path,
                futures_horizon_manifest_sha256=fin_cfg.futures_horizon_manifest_sha256,
                futures_hierarchy_mode=fin_cfg.futures_hierarchy_mode,
                futures_hierarchy_initial_gain=fin_cfg.futures_hierarchy_initial_gain,
                futures_hierarchy_manifest_path=fin_cfg.futures_hierarchy_manifest_path,
                futures_hierarchy_manifest_sha256=fin_cfg.futures_hierarchy_manifest_sha256,
                futures_joint_market_tokens=fin_cfg.futures_joint_market_tokens,
                futures_opening_reference_feature=(
                    config.trading.tw_futures_portfolio_opening_reference_path is not None
                ),
                futures_denomination_reference_capital=(
                    config.trading.tw_futures_portfolio_integer_initial_capital
                ),
            )
        model = model_type(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            d_model=fin_cfg.d_model,
            attention_mode=fin_cfg.attention_mode,
            use_latent_factors=fin_cfg.use_latent_factors,
            use_market_tokens=fin_cfg.use_market_tokens,
            use_flash_attention=fin_cfg.use_flash_attention,
            use_time_pos=fin_cfg.use_time_pos,
            use_symbol_pos=fin_cfg.use_symbol_pos,
            symbol_position_capacity=fin_cfg.symbol_position_capacity,
            input_dropout=fin_cfg.input_dropout,
            sanitize_inputs=fin_cfg.sanitize_inputs,
            amp_native_position_add=fin_cfg.amp_native_position_add,
            temporal_self_attention_fast_path=fin_cfg.temporal_self_attention_fast_path,
            compiled_cross_attention_backend=fin_cfg.compiled_cross_attention_backend,
            sdpa_batch_limit=fin_cfg.sdpa_batch_limit,
            norm_type=fin_cfg.norm_type,
            ffn_type=fin_cfg.ffn_type,
            qk_norm=fin_cfg.qk_norm,
            rope_temporal=fin_cfg.rope_temporal,
            rope_base=fin_cfg.rope_base,
            temporal_layers=fin_cfg.temporal_layers,
            temporal_heads=fin_cfg.temporal_heads,
            temporal_ffn_mult=fin_cfg.temporal_ffn_mult,
            temporal_pooling=fin_cfg.temporal_pooling,
            temporal_query_mode=fin_cfg.temporal_query_mode,
            temporal_basis_families=fin_cfg.temporal_basis_families,
            temporal_basis_disabled_families=(
                fin_cfg.temporal_basis_disabled_families
            ),
            temporal_basis_components=fin_cfg.temporal_basis_components,
            temporal_basis_components_by_family=(
                fin_cfg.temporal_basis_components_by_family
            ),
            temporal_basis_novelty_threshold=(
                fin_cfg.temporal_basis_novelty_threshold
            ),
            temporal_basis_input=fin_cfg.temporal_basis_input,
            temporal_basis_overrides=temporal_basis_overrides,
            cross_layers=fin_cfg.cross_layers,
            cross_heads=fin_cfg.cross_heads,
            cross_ffn_mult=fin_cfg.cross_ffn_mult,
            joint_layers=fin_cfg.joint_layers,
            joint_heads=fin_cfg.joint_heads,
            joint_ffn_mult=fin_cfg.joint_ffn_mult,
            latent_layers=fin_cfg.latent_layers,
            num_latent_factors=fin_cfg.num_latent_factors,
            num_market_tokens=fin_cfg.num_market_tokens,
            market_layers=fin_cfg.market_layers,
            head_hidden_dim=fin_cfg.head_hidden_dim,
            head_layers=fin_cfg.head_layers,
            dropout=fin_cfg.dropout,
            default_temperature=fin_cfg.default_temperature,
            entmax_dense_backward=config.training.day_trade_dense_allocation_backward,
            portfolio_mode=portfolio_mode,
            portfolio_activation=config.trading.portfolio_activation,
            portfolio_output_mode=fin_cfg.portfolio_output_mode,
            center_long_short_logits=fin_cfg.center_long_short_logits,
            projection_l1_scale_by_active_count=(
                fin_cfg.projection_l1_scale_by_active_count
            ),
            max_full_tokens=fin_cfg.max_full_tokens,
            checkpoint_blocks=fin_cfg.checkpoint_blocks,
            return_aux=fin_cfg.return_aux,
            return_aux_details=fin_cfg.return_aux_details,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
            categorical_feature_indices=_feature_indices_from_patterns(
                feature_names,
                fin_cfg.categorical_feature_names,
            ),
            categorical_embedding_dim=fin_cfg.categorical_embedding_dim,
            categorical_embedding_cardinality=fin_cfg.categorical_embedding_cardinality,
            candle_dropout=fin_cfg.candle_dropout,
            causal_feature_rms_normalization=(
                fin_cfg.causal_feature_rms_normalization
            ),
            causal_feature_window_rms_normalization=(
                fin_cfg.causal_feature_window_rms_normalization
            ),
            window_rms_observation_pairs=window_observation_pairs,
            window_rms_passthrough_indices=window_passthrough_indices,
            window_rms_epsilon=fin_cfg.causal_feature_scale_epsilon,
            causal_feature_compression=fin_cfg.causal_feature_compression,
            causal_feature_compression_indices=(
                _feature_indices_from_patterns(
                    feature_names,
                    fin_cfg.causal_feature_compression_patterns,
                )
            ),
            feature_bottleneck_dim=fin_cfg.feature_bottleneck_dim,
            feature_svd_components=fin_cfg.feature_svd_components,
            factorized_input_compile=bool(config.training.enable_torch_compile),
            temporal_basis_algebraic_contraction=(
                fin_cfg.temporal_basis_algebraic_contraction
            ),
            temporal_basis_fp32_contraction=fin_cfg.temporal_basis_fp32_contraction,
            temporal_blocks_fp32=fin_cfg.temporal_blocks_fp32,
            portfolio_blocks_fp32=fin_cfg.portfolio_blocks_fp32,
            portfolio_risk_calibration=fin_cfg.portfolio_risk_calibration,
            factorized_frozen_encoder_cache_bytes=fin_cfg.factorized_frozen_encoder_cache_bytes,
            candle_projection_fp32=fin_cfg.candle_projection_fp32,
            factorized_compact_projection=fin_cfg.factorized_compact_projection,
            factorized_sparse_projection=fin_cfg.factorized_sparse_projection,
            factorized_sparse_cache_bytes=fin_cfg.factorized_sparse_cache_bytes,
            factorized_compact_stream_chunk_bytes=fin_cfg.factorized_compact_stream_chunk_bytes,
            daily_context_num_features=len(daily_context_feature_names or ()),
            daily_context_categorical_feature_indices=(
                _feature_indices_from_patterns(
                    daily_context_feature_names,
                    fin_cfg.categorical_feature_names,
                )
            ),
            daily_context_lookback=fin_cfg.daily_context_lookback,
            daily_context_layers=fin_cfg.daily_context_layers,
            daily_context_pooling=fin_cfg.daily_context_pooling,
            execution_mode=getattr(config.trading, "execution_mode", "naive"),
            overnight_fixed_close_to_open=config.trading.tw_overnight_fixed_close_to_open,
            **derivative_kwargs,
            **executable_kwargs,
        )
        from stockagent.models.kernel_backends import configure_model_kernels
        configure_model_kernels(model, fin_cfg)
        if getattr(fin_cfg, "decision_rate_mode", "off") != "off":
            from stockagent.models.decision_rate import install
            install(model, fin_cfg.decision_rate_mode)
        return model

    if model_name in _GRADIENT_BOOSTED_PORTFOLIO_TRANSFORMER_NAMES:
        gbpt_cfg = config.training.gradient_boosted_portfolio_transformer
        portfolio_mode = str(gbpt_cfg.portfolio_mode).strip().lower().replace("-", "_")
        if portfolio_mode in {"", "auto"}:
            portfolio_mode = "long_only" if config.trading.long_only else "long_short"
        return GradientBoostedPortfolioTransformer(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            d_model=gbpt_cfg.d_model,
            temporal_layers=gbpt_cfg.temporal_layers,
            temporal_heads=gbpt_cfg.temporal_heads,
            temporal_ffn_mult=gbpt_cfg.temporal_ffn_mult,
            market_layers=gbpt_cfg.market_layers,
            market_heads=gbpt_cfg.market_heads,
            market_ffn_mult=gbpt_cfg.market_ffn_mult,
            num_market_tokens=gbpt_cfg.num_market_tokens,
            head_hidden_dim=gbpt_cfg.head_hidden_dim,
            head_layers=gbpt_cfg.head_layers,
            dropout=gbpt_cfg.dropout,
            input_dropout=gbpt_cfg.input_dropout,
            use_time_pos=gbpt_cfg.use_time_pos,
            use_symbol_pos=gbpt_cfg.use_symbol_pos,
            dynamic_market_tokens=gbpt_cfg.dynamic_market_tokens,
            dynamic_token_gate_init=gbpt_cfg.dynamic_token_gate_init,
            num_residual_stages=gbpt_cfg.num_residual_stages,
            stage_eta=gbpt_cfg.stage_eta,
            trainable_eta=gbpt_cfg.trainable_eta,
            eta_max=gbpt_cfg.eta_max,
            detach_stage_condition=gbpt_cfg.detach_stage_condition,
            default_temperature=gbpt_cfg.default_temperature,
            portfolio_mode=portfolio_mode,
            portfolio_activation=config.trading.portfolio_activation,
            portfolio_output_mode=gbpt_cfg.portfolio_output_mode,
            center_final_logits=gbpt_cfg.center_final_logits,
            return_aux=gbpt_cfg.return_aux,
            return_aux_details=gbpt_cfg.return_aux_details,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in _BOTTLENECK_PORTFOLIO_AUTOENCODER_NAMES:
        bpae_cfg = config.training.bottleneck_portfolio_autoencoder
        return BottleneckPortfolioAutoencoder(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            d_model=bpae_cfg.d_model,
            z_dim=bpae_cfg.z_dim,
            temporal_type=bpae_cfg.temporal_type,
            temporal_layers=bpae_cfg.temporal_layers,
            asset_encoder_type=bpae_cfg.asset_encoder_type,
            asset_encoder_layers=bpae_cfg.asset_encoder_layers,
            n_heads=bpae_cfg.n_heads,
            num_inducing_points=bpae_cfg.num_inducing_points,
            ffn_mult=bpae_cfg.ffn_mult,
            dropout=bpae_cfg.dropout,
            long_short=bpae_cfg.long_short if not config.trading.long_only else False,
            portfolio_activation=config.trading.portfolio_activation,
            noise_std=bpae_cfg.noise_std,
            return_aux=bpae_cfg.return_aux,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in {"tcn_hybrid_tabular_resnet", "tcn_hybrid", "tcn_tabresnet"}:
        tcn_cfg = config.training.tcn_hybrid_tabular_resnet
        return CrossSectionalTCNHybridTabularResNet(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            embedding_dim=tcn_cfg.embedding_dim,
            encoder_hidden_dim=tcn_cfg.encoder_hidden_dim,
            encoder_blocks=tcn_cfg.encoder_blocks,
            tcn_blocks=tcn_cfg.tcn_blocks,
            tcn_kernel_size=tcn_cfg.tcn_kernel_size,
            dropout=tcn_cfg.dropout,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in {"temporal_tabular_resnet", "temporal_resnet", "temporal_tabresnet"}:
        ttab_cfg = config.training.temporal_tabular_resnet
        return CrossSectionalTemporalTabularResNet(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            temporal_hidden_dim=ttab_cfg.temporal_hidden_dim,
            temporal_layers=ttab_cfg.temporal_layers,
            temporal_dropout=ttab_cfg.temporal_dropout,
            embedding_dim=ttab_cfg.embedding_dim,
            hidden_dim=ttab_cfg.hidden_dim,
            n_blocks=ttab_cfg.n_blocks,
            dropout=ttab_cfg.dropout,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
        )

    if model_name in {"cross_sectional_temporal_portfolio_model", "portfolio_multitask", "cstpm"}:
        cstpm_cfg = config.training.cross_sectional_temporal_portfolio_model
        return CrossSectionalTemporalPortfolioModel(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            stock_embedding_dim=cstpm_cfg.d_model,
            stock_hidden_dim=cstpm_cfg.scorer_hidden,
            stock_n_blocks=cstpm_cfg.scorer_blocks,
            cross_hidden_dim=cstpm_cfg.d_model,
            cross_heads=cstpm_cfg.heads,
            cross_layers=cstpm_cfg.layers,
            dropout=cstpm_cfg.dropout,
            regime_classes=cstpm_cfg.regime_classes,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            runtime_shape_check=config.training.runtime_shape_check,
            allow_dynamic_symbols=config.training.allow_dynamic_symbols,
            candidate_top_m=cstpm_cfg.candidate_k,
            portfolio_top_k=cstpm_cfg.trade_k,
        )

    if model_name == "classical":
        from stockagent.models.classical import CrossSectionalClassical
        return CrossSectionalClassical(
            lookback=lookback, num_features=num_features, num_symbols=num_symbols,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            kind=config.training.classical.kind,
        )

    if model_name in {"lightgbm", "lgbm"}:
        lgbm_cfg = config.training.lightgbm
        return CrossSectionalLightGBM(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            use_gpu=lgbm_cfg.use_gpu,
            gpu_device_id=lgbm_cfg.gpu_device_id,
            n_estimators=lgbm_cfg.n_estimators,
            num_leaves=lgbm_cfg.num_leaves,
            max_depth=lgbm_cfg.max_depth,
            learning_rate=lgbm_cfg.learning_rate,
            subsample=lgbm_cfg.subsample,
            colsample_bytree=lgbm_cfg.colsample_bytree,
            reg_lambda=lgbm_cfg.reg_lambda,
            n_jobs=lgbm_cfg.n_jobs,
            random_state=lgbm_cfg.random_state,
        )

    if model_name in {"xgboost", "xgb"}:
        xgb_cfg = config.training.xgboost
        return CrossSectionalXGBoost(
            lookback=lookback,
            num_features=num_features,
            num_symbols=num_symbols,
            long_only=config.trading.long_only,
            portfolio_activation=config.trading.portfolio_activation,
            use_gpu=xgb_cfg.use_gpu,
            gpu_device_id=xgb_cfg.gpu_device_id,
            n_estimators=xgb_cfg.n_estimators,
            max_depth=xgb_cfg.max_depth,
            learning_rate=xgb_cfg.learning_rate,
            subsample=xgb_cfg.subsample,
            colsample_bytree=xgb_cfg.colsample_bytree,
            reg_lambda=xgb_cfg.reg_lambda,
            n_jobs=xgb_cfg.n_jobs,
            random_state=xgb_cfg.random_state,
        )

    raise ValueError(
        "Unsupported training.model_name='"
        f"{config.training.model_name}'. "
        "Supported values: mlp, ft_transformer, tabular_resnet, multi_stock_tcn, "
        "efficient_tcn_tabular_set_portfolio, tcn_hybrid_tabular_resnet, "
        "latent_factor_market_token_portfolio, low_rank_market_transformer_portfolio, "
        "transformer_base_portfolio, financial_transformer, executable_portfolio_transformer, "
        "gradient_boosted_portfolio_transformer, "
        "bottleneck_portfolio_autoencoder, temporal_tabular_resnet, "
        "cross_sectional_temporal_portfolio_model, lightgbm, xgboost"
    )
