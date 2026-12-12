from __future__ import annotations

import numpy as np
import torch
from torch.utils.data import Dataset

from stockagent.backtest.tw_commission_rebate import (
    commission_rebate_calendar,
    normalize_commission_rebate_timing,
)
from stockagent.backtest.tw_execution import (
    TW_CARRYING_EXECUTION_MODES,
    TW_STOCK_FUTURES_DAY_TRADE_EXECUTION_MODES,
    TW_STOCK_FUTURES_INTEGER_DAY_TRADE_EXECUTION_MODES,
    normalize_execution_mode,
    official_tw_short_initial_margin_rates,
)
from stockagent.data.panel import PanelData
from stockagent.data.tw_stock_futures_minute import MINUTE_MODE, TAPE_FIELDS, HYBRID_TAPE_FIELDS
from stockagent.data.walkforward import normalize_lookback_context


def execution_feature_lag(execution_mode: str) -> int:
    """Return the number of complete sessions available before execution.

    ``naive`` preserves the historical same-row tensor contract.  Every
    exchange-aware Taiwan mode uses close-complete rows through ``t-1``. An
    explicitly enabled opening-gap channel is stored on the final ``t-1`` row
    and exposes only ``open[t] / close[t-1]`` to day-trade and carrying heads.
    The lag remains one because no session-``t`` row, realised close, high/low,
    or full-session volume enters the feature window.
    """

    mode = normalize_execution_mode(execution_mode)
    return 0 if mode in {"naive", "crypto_perpetual"} else 1


def _crypto_lifecycle_force_exit_mask(
    alive_mask: np.ndarray,
    finite_forward_return: np.ndarray,
) -> np.ndarray:
    """Missing forward labels never establish a causal liquidation event.

    Keep this shape-validated helper for callers, but do not infer an exit from
    future coverage. A genuine dated settlement belongs to the explicit panel
    force-exit contract. An unvalued held interval must fail in the ledger.
    """

    alive = np.asarray(alive_mask, dtype=bool)
    finite = np.asarray(finite_forward_return, dtype=bool)
    if alive.shape != finite.shape or alive.ndim != 2:
        raise ValueError(
            "crypto lifecycle masks must be matching two-dimensional [T,S] arrays"
        )
    return np.zeros_like(alive, dtype=bool)


def _dual_session_return_components(
    panel: PanelData,
) -> tuple[np.ndarray, np.ndarray]:
    """Split prior-close-to-current-close valuation into two causal phases.

    ``PanelData.raw_close_returns_1d[t]`` is aligned as close[t] to the next
    reconstructed close mark.  Open/close execution rows instead own the
    current exchange session, so row ``t`` needs close[t-1] -> open[t] and
    open[t] -> close[t].  The split below deliberately preserves the raw cash
    ledger's stale-mark/corporate-action convention: whenever the reconstructed
    close-to-close return is finite, both components add back to it exactly.

    Missing opening quotes receive a zero overnight component and the complete
    close-to-close movement is recognized in the close phase.  This is correct
    for a carried position and open-side masks prohibit fabricating an order.
    """

    if panel.raw_close_returns_1d is None:
        raise ValueError(
            "dual-session Taiwan execution requires PanelData.raw_close_returns_1d"
        )
    if panel.open_prices is None or panel.intraday_returns is None:
        raise ValueError(
            "dual-session Taiwan execution requires PanelData.open_prices and "
            "PanelData.intraday_returns"
        )
    raw_forward = np.asarray(panel.raw_close_returns_1d, dtype=np.float64)
    opens = np.asarray(panel.open_prices, dtype=np.float64)
    closes = np.asarray(panel.close_prices, dtype=np.float64)
    direct_intraday = np.asarray(panel.intraday_returns, dtype=np.float64)
    expected = panel.tradable_mask.shape
    if any(
        values.shape != expected
        for values in (raw_forward, opens, closes, direct_intraday)
    ):
        raise ValueError(
            "dual-session return inputs must all match tradable_mask [T,S]"
        )

    rows = int(raw_forward.shape[0])
    session_total = np.full(expected, np.nan, dtype=np.float64)
    if rows > 1:
        session_total[1:] = raw_forward[:-1]

    prior_closes = np.full(expected, np.nan, dtype=np.float64)
    if rows > 1:
        prior_closes[1:] = closes[:-1]
    valid_gap = (
        np.isfinite(opens)
        & (opens > 0.0)
        & np.isfinite(prior_closes)
        & (prior_closes > 0.0)
    )
    opening = np.zeros(expected, dtype=np.float64)
    opening[valid_gap] = np.log(opens[valid_gap] / prior_closes[valid_gap])

    closing = np.full(expected, np.nan, dtype=np.float64)
    finite_total = np.isfinite(session_total)
    closing[finite_total] = session_total[finite_total] - opening[finite_total]

    # The first panel row has no preceding cash mark.  It can still open a new
    # position and earn the observed open-to-close interval.
    if rows:
        opening[0] = 0.0
        first_direct = np.isfinite(direct_intraday[0])
        closing[0, first_direct] = direct_intraday[0, first_direct]

    # A fresh incarnation after a reset may have no close-to-close transition
    # but can still support a same-session entry.  Use only its direct
    # open-to-close return; no prior position is allowed to bridge the reset.
    direct_only = ~finite_total & np.isfinite(direct_intraday)
    closing[direct_only] = direct_intraday[direct_only]
    opening[direct_only] = 0.0
    return (
        opening.astype(np.float32, copy=False),
        closing.astype(np.float32, copy=False),
    )


class CrossSectionalDataset(Dataset[dict[str, torch.Tensor]]):
    def __init__(
        self,
        panel: PanelData,
        date_indices: np.ndarray,
        lookback: int,
        *,
        allow_empty: bool = False,
        include_volume_notional: bool = True,
        execution_mode: str = "naive",
        lookback_context: str = "panel_history",
        short_capacity_limit_enabled: bool = True,
        day_trade_unlimited_margin_conversion: bool = False,
        tw_corporate_action_mode: str = "avoid",
        tw_commission_rebate_timing: str = "monthly_15th",
        futures_account_source: object | None = None,
    ) -> None:
        self.lookback = int(lookback)
        if self.lookback <= 0:
            raise ValueError(f"lookback must be positive, got {lookback!r}")
        self.execution_mode = normalize_execution_mode(execution_mode)
        if getattr(panel, "inference_year", None) is not None:
            from stockagent.data.inference_scope import year_decision_mask
            allowed = year_decision_mask(panel.dates, panel.inference_year)
            requested = np.asarray(date_indices)
            if (requested.ndim != 1 or (requested.size and requested.dtype.kind not in "iu")
                    or np.any(requested < 0)
                    or np.any(requested >= len(allowed))):
                raise ValueError("inference decision indices must be valid nonnegative calendar rows")
            if requested.size and not allowed[requested].all():
                raise ValueError("decision rows exceed the declared inference year; earlier features are context only")
        # Explicit source binding is deliberately separate from enabling an
        # experiment: checkpoint and full lifecycle gates still apply.
        self.futures_account_source_fingerprint: str | None = None
        self.futures_execution_release_fingerprint: str | None = None
        self._futures_account_source = futures_account_source
        if futures_account_source is not None and self.execution_mode != "tw_stock_context_futures_portfolio":
            raise ValueError("dated futures source requires stock-context futures execution")
        history = getattr(panel, "feature_history", None)
        self.feature_row_offset = 0
        if history is not None:
            from stockagent.data.futures_feature_history import FuturesFeatureHistory
            if (not isinstance(history, FuturesFeatureHistory)
                    or futures_account_source is None
                    or self.execution_mode != "tw_stock_context_futures_portfolio"):
                raise ValueError("feature history requires its bound dated futures account source")
            history.verify(panel)
            self.feature_row_offset = history.prefix_rows
        self.day_trade_unlimited_margin_conversion = bool(
            day_trade_unlimited_margin_conversion
        )
        carrying_execution = (
            self.execution_mode in TW_CARRYING_EXECUTION_MODES
            or (
                self.execution_mode == "tw_day_trade"
                and self.day_trade_unlimited_margin_conversion
            )
        )
        futures_execution = self.execution_mode in {
            "tw_index_futures_day",
            "tw_index_derivatives_day",
        }
        futures_portfolio_execution = self.execution_mode == "tw_futures_portfolio_day"
        stock_context_futures_portfolio_execution = (
            self.execution_mode == "tw_stock_context_futures_portfolio"
        )
        stock_futures_day_trade_execution = (
            self.execution_mode in TW_STOCK_FUTURES_DAY_TRADE_EXECUTION_MODES
        )
        stock_futures_integer_execution = (
            self.execution_mode
            in TW_STOCK_FUTURES_INTEGER_DAY_TRADE_EXECUTION_MODES
        )
        derivatives_day_execution = self.execution_mode == "tw_index_derivatives_day"
        self.lookback_context = normalize_lookback_context(lookback_context)
        self.short_capacity_limit_enabled = bool(short_capacity_limit_enabled)
        self.tw_commission_rebate_timing = normalize_commission_rebate_timing(
            tw_commission_rebate_timing
        )
        self.tw_corporate_action_mode = str(tw_corporate_action_mode).strip().lower()
        if self.tw_corporate_action_mode not in {"avoid", "exact"}:
            raise ValueError("tw_corporate_action_mode must be 'avoid' or 'exact'")
        self.date_indices = np.array(
            sorted(np.asarray(date_indices, dtype=np.int64).tolist()), dtype=np.int64
        )
        futures_benchmark_valid: np.ndarray | None = None
        day_trade_eligible: np.ndarray | None = None
        day_trade_short_open: np.ndarray | None = None
        day_trade_can_buy_open: np.ndarray | None = None
        day_trade_can_sell_open: np.ndarray | None = None
        unresolved_corporate_action = (
            None
            if panel.unresolved_corporate_action_mask is None
            else np.asarray(panel.unresolved_corporate_action_mask, dtype=bool)
        )
        all_corporate_action_avoidance = (
            None
            if getattr(panel, "corporate_action_avoidance_mask", None) is None
            else np.asarray(panel.corporate_action_avoidance_mask, dtype=bool)
        )
        cash_dividend_yield = getattr(panel, "cash_dividend_yield", None)
        cash_dividend_delay = getattr(
            panel, "cash_dividend_payment_delay_sessions", None
        )
        if (cash_dividend_yield is None) != (cash_dividend_delay is None):
            raise ValueError(
                "PanelData exact cash-dividend amount and payment tensors must "
                "be supplied together"
            )
        if cash_dividend_yield is not None:
            cash_dividend_yield = np.asarray(cash_dividend_yield, dtype=np.float32)
            cash_dividend_delay = np.asarray(cash_dividend_delay, dtype=np.int64)
            if (
                cash_dividend_yield.shape != panel.tradable_mask.shape
                or cash_dividend_delay.shape != panel.tradable_mask.shape
            ):
                raise ValueError(
                    "PanelData exact cash-dividend tensors must match tradable_mask"
                )
        if carrying_execution and self.tw_corporate_action_mode == "exact":
            if cash_dividend_yield is None:
                raise ValueError(
                    f"exact {self.execution_mode} requires a receipt-verified "
                    "MOPS cash-dividend amount/payment archive"
                )
        elif carrying_execution:
            # Avoid mode needs the full interval beginning at the last close
            # where both a long and short can be flattened. A single exact
            # yield cell at the last cum-right close is insufficient when that
            # close is limit-blocked or halted.
            if all_corporate_action_avoidance is not None:
                unresolved_corporate_action = all_corporate_action_avoidance
            elif cash_dividend_yield is not None and bool(
                (cash_dividend_yield > 0.0).any()
            ):
                raise ValueError(
                    f"avoid {self.execution_mode} requires "
                    "PanelData.corporate_action_avoidance_mask when exact "
                    "entitlement events are present"
                )
            cash_dividend_yield = None
            cash_dividend_delay = None
        if carrying_execution and unresolved_corporate_action is None:
            raise ValueError(
                f"{self.execution_mode} requires "
                "PanelData.unresolved_corporate_action_mask; cash positions "
                "require receipt-verified official ex-date avoidance "
                "transitions"
            )
        if (
            unresolved_corporate_action is not None
            and unresolved_corporate_action.shape != panel.tradable_mask.shape
        ):
            raise ValueError(
                "PanelData.unresolved_corporate_action_mask must match "
                "tradable_mask shape"
            )
        if (
            all_corporate_action_avoidance is not None
            and all_corporate_action_avoidance.shape != panel.tradable_mask.shape
        ):
            raise ValueError(
                "PanelData.corporate_action_avoidance_mask must match "
                "tradable_mask shape"
            )
        overnight_returns = np.zeros(panel.tradable_mask.shape, dtype=np.float32)
        derivative_candidate_features: np.ndarray | None = None
        derivative_candidate_mask: np.ndarray | None = None
        stock_futures_daily: object | None = None
        stock_context_futures_daily: object | None = None
        stock_context_futures_liquidation: np.ndarray | None = None
        if futures_execution:
            market = getattr(panel, "index_futures_day_session", None)
            reference_product = getattr(panel, "index_futures_reference_product", None)
            if market is None or not reference_product:
                raise ValueError(
                    f"{self.execution_mode} requires train.py to attach aligned "
                    "TAIFEX day-session data to PanelData"
                )
            if not np.array_equal(
                np.asarray(panel.dates, dtype="datetime64[D]"),
                np.asarray(market.dates, dtype="datetime64[D]"),
            ):
                raise ValueError("stock panel and futures market dates must align")
            reference_returns = np.asarray(
                market.reference_log_returns(reference_product),
                dtype=np.float32,
            )
            reference_valid = np.asarray(
                market.reference_tradable_mask(reference_product),
                dtype=bool,
            )
            futures_benchmark_valid = np.asarray(
                market.reference_rolling_buy_hold_tradable_mask(reference_product),
                dtype=bool,
            )
            target_returns = np.broadcast_to(
                reference_returns[:, None], panel.tradable_mask.shape
            ).copy()
            if self.execution_mode == "tw_index_futures_day":
                derivative_candidate_features = getattr(
                    panel, "index_futures_candidate_features", None
                )
                derivative_candidate_mask = getattr(
                    panel, "index_futures_candidate_mask", None
                )
                futures_execution_returns = getattr(
                    panel, "index_futures_execution_returns", None
                )
                if (
                    derivative_candidate_features is None
                    or derivative_candidate_mask is None
                    or futures_execution_returns is None
                ):
                    raise ValueError(
                        "tw_index_futures_day requires causal 18-slot model "
                        "context and exact executor returns"
                    )
                derivative_candidate_features = np.asarray(
                    derivative_candidate_features, dtype=np.float32
                )
                derivative_candidate_mask = np.asarray(
                    derivative_candidate_mask, dtype=bool
                )
                futures_execution_returns = np.asarray(
                    futures_execution_returns, dtype=np.float32
                )
                if (
                    derivative_candidate_features.ndim != 3
                    or derivative_candidate_features.shape[:2]
                    != derivative_candidate_mask.shape
                    or futures_execution_returns.shape
                    != (derivative_candidate_mask.shape[0], 18, 3)
                    or derivative_candidate_features.shape[0] != panel.num_dates
                    or derivative_candidate_mask.shape[1] < 18
                ):
                    raise ValueError(
                        "tw_index_futures_day context must be [T,K>=18,F], mask "
                        "[T,K], and execution returns [T,18,3]"
                    )
                overnight_returns = futures_execution_returns
            elif derivatives_day_execution:
                derivative_returns = getattr(
                    panel, "index_derivatives_simple_returns", None
                )
                derivative_candidate_features = getattr(
                    panel, "index_derivatives_candidate_features", None
                )
                derivative_candidate_mask = getattr(
                    panel, "index_derivatives_candidate_mask", None
                )
                if (
                    derivative_returns is None
                    or derivative_candidate_features is None
                    or derivative_candidate_mask is None
                ):
                    raise ValueError(
                        "tw_index_derivatives_day requires aligned causal "
                        "relative-tenor candidates"
                    )
                derivative_returns = np.asarray(derivative_returns, dtype=np.float32)
                derivative_candidate_features = np.asarray(
                    derivative_candidate_features, dtype=np.float32
                )
                derivative_candidate_mask = np.asarray(
                    derivative_candidate_mask, dtype=bool
                )
                if (
                    derivative_returns.ndim not in {2, 3}
                    or derivative_returns.shape[0] != panel.num_dates
                    or derivative_candidate_mask.shape != derivative_returns.shape[:2]
                    or (
                        derivative_returns.ndim == 3
                        and derivative_returns.shape[2] != 2
                    )
                    or derivative_candidate_features.shape[:2]
                    != (panel.num_dates, derivative_returns.shape[1] - 6)
                ):
                    raise ValueError(
                        "relative-tenor returns/mask/features have invalid shapes"
                    )
                overnight_returns = derivative_returns
        elif stock_futures_day_trade_execution:
            stock_futures_daily = getattr(
                panel, "stock_futures_day_trade_daily", None
            )
            if stock_futures_daily is None:
                raise ValueError(
                    f"{self.execution_mode} requires the attached causal "
                    "front-month stock-futures data contract"
                )
            if not np.array_equal(
                np.asarray(panel.dates, dtype="datetime64[D]"),
                np.asarray(stock_futures_daily.dates, dtype="datetime64[D]"),
            ) or tuple(str(value) for value in panel.symbols) != tuple(
                str(value) for value in stock_futures_daily.symbols
            ):
                raise ValueError(
                    "stock panel and stock-futures execution contract must share "
                    "the exact ordered date/symbol axes"
                )
            target_returns = np.asarray(
                stock_futures_daily.intraday_log_returns,
                dtype=np.float32,
            )
            policy_eligible = np.asarray(
                stock_futures_daily.policy_eligible_mask,
                dtype=bool,
            )
            futures_executable = np.asarray(
                stock_futures_daily.executable_mask,
                dtype=bool,
            )
            fixed_round_trip_cost = np.asarray(
                stock_futures_daily.round_trip_cost_rate_per_open_notional,
                dtype=np.float32,
            )
            expected_shape = panel.tradable_mask.shape
            if any(
                values.shape != expected_shape
                for values in (
                    target_returns,
                    policy_eligible,
                    futures_executable,
                    fixed_round_trip_cost,
                )
            ):
                raise ValueError(
                    "stock-futures execution arrays must match the stock panel [T,S]"
                )
            active = futures_executable
            if np.any(
                active
                & (
                    ~np.isfinite(target_returns)
                    | ~np.isfinite(fixed_round_trip_cost)
                    | (fixed_round_trip_cost < 0.0)
                )
            ):
                raise ValueError(
                    "executable stock-futures rows require finite returns and "
                    "non-negative round-trip costs"
                )
            # Executor-only auxiliary side channel; never a model feature.
            if stock_futures_integer_execution:
                integer_execution = getattr(
                    stock_futures_daily, "integer_candidate_execution", None
                )
                expected_integer_shape = (
                    panel.num_dates,
                    panel.tradable_mask.shape[1],
                    2,
                    (HYBRID_TAPE_FIELDS if getattr(stock_futures_daily, "contract_version", 1) == 2
                     else TAPE_FIELDS) if self.execution_mode == MINUTE_MODE else 5,
                )
                from stockagent.data.tw_stock_futures_carry import (
                    CARRY_TAPE_FIELDS_BY_VERSION,
                )
                if getattr(stock_futures_daily, "contract_version", 1) in CARRY_TAPE_FIELDS_BY_VERSION:
                    expected_integer_shape = (panel.num_dates, panel.tradable_mask.shape[1],
                                              stock_futures_daily.carry_metadata["lanes"], CARRY_TAPE_FIELDS_BY_VERSION[stock_futures_daily.contract_version])
                if integer_execution is None or tuple(
                    np.asarray(integer_execution).shape
                ) != expected_integer_shape:
                    raise ValueError(
                        "integer stock-futures execution requires candidate "
                        f"tensor {expected_integer_shape}"
                    )
                overnight_returns = np.asarray(
                    integer_execution, dtype=np.float32
                )
            else:
                overnight_returns = fixed_round_trip_cost
        elif futures_portfolio_execution:
            target_returns = np.asarray(panel.returns_1d, dtype=np.float32)
            futures_daily = getattr(panel, "futures_portfolio_daily", None)
            if futures_daily is None:
                raise ValueError(
                    "tw_futures_portfolio_day requires the attached fixed-fee "
                    "futures data contract"
                )
            fixed_fee_rates = np.asarray(
                futures_daily.fee_rate_per_open_notional,
                dtype=np.float32,
            )
            if fixed_fee_rates.shape != panel.tradable_mask.shape:
                raise ValueError("futures fee-rate matrix must match the panel [T,S]")
            active = (
                np.asarray(panel.tradable_mask, dtype=bool)
                | np.asarray(panel.force_exit_mask, dtype=bool)
                | np.asarray(
                    futures_daily.can_hold_overnight_mask,
                    dtype=bool,
                )
            )
            if np.any(
                active & (~np.isfinite(fixed_fee_rates) | (fixed_fee_rates < 0.0))
            ):
                raise ValueError(
                    "active futures rows require finite non-negative fixed fee rates"
                )
            # This existing tensor is an executor-only auxiliary side channel,
            # never a model feature.  For this mode it carries per-contract
            # fixed commission divided by the row's opening contract notional.
            overnight_returns = fixed_fee_rates
        elif stock_context_futures_portfolio_execution:
            stock_context_futures_daily = getattr(
                panel, "stock_context_futures_portfolio_daily", None
            )
            if stock_context_futures_daily is None:
                raise ValueError(
                    "tw_stock_context_futures_portfolio requires the attached "
                    "full-stock-context/all-futures data contract"
                )
            if getattr(stock_context_futures_daily, "futures_account_calendar", None) is not None:
                if futures_account_source is None:
                    raise ValueError(
                        "dual futures account calendar requires event-aware dataset, "
                        "training, evaluation and report integration; its settlement tape cannot be discarded"
                    )
                from stockagent.training.futures_account_bridge import PreparedFuturesAccountSource
                if not isinstance(futures_account_source, PreparedFuturesAccountSource):
                    raise ValueError("dated futures dataset requires a prepared event source")
                futures_account_source.verify_identity()
                if futures_account_source.decision_execution is None:
                    raise ValueError("dated futures dataset requires the prepared decision execution tape")
                attached_source = PreparedFuturesAccountSource.from_daily(stock_context_futures_daily, panel.dates)
                if attached_source.fingerprint != futures_account_source.fingerprint:
                    raise ValueError("dated futures dataset source differs from the attached event tape")
                self.futures_account_source_fingerprint = futures_account_source.fingerprint
                self.futures_execution_release_fingerprint = futures_account_source.execution_release_fingerprint
            elif futures_account_source is not None:
                raise ValueError("dated futures source cannot label a legacy dataset")
            if not np.array_equal(
                np.asarray(panel.dates, dtype="datetime64[D]"),
                np.asarray(stock_context_futures_daily.dates, dtype="datetime64[D]"),
            ):
                raise ValueError("stock panel and all-futures sidecar dates must align")
            derivative_candidate_features = np.asarray(
                stock_context_futures_daily.candidate_features,
                dtype=np.float32,
            )
            derivative_candidate_mask = np.asarray(
                stock_context_futures_daily.candidate_mask,
                dtype=bool,
            )
            if futures_account_source is None:
                stock_context_futures_liquidation = np.asarray(
                    stock_context_futures_daily.must_liquidate_mask,
                    dtype=bool,
                ).copy()
            else:
                # Row admission and execution must use the same source-pinned
                # liquidation channel even if the attached panel is edited.
                stock_context_futures_liquidation = np.asarray(
                    futures_account_source.decision_execution[..., 2].numpy(), dtype=bool,
                )
            from stockagent.data.tw_futures_portfolio_daily import futures_slot_layout_version
            slots = len(stock_context_futures_daily.symbols)
            if futures_slot_layout_version(slots) != stock_context_futures_daily.futures_data_contract_version:
                raise ValueError("stock-context futures sidecar slot layout/version mismatch")
            if (
                derivative_candidate_features.ndim != 3
                or derivative_candidate_features.shape[:2]
                != derivative_candidate_mask.shape
                or derivative_candidate_features.shape[0] != panel.num_dates
                or derivative_candidate_mask.shape[1] != slots
                or stock_context_futures_liquidation.shape
                != derivative_candidate_mask.shape
            ):
                raise ValueError(
                    f"stock-context futures sidecar requires context [T,{slots},F], "
                    f"mask [T,{slots}], and liquidation [T,{slots}]"
                )
            # Stock returns remain a shape-compatible placeholder for generic
            # dataset/report plumbing. The dedicated executor consumes only
            # the packed futures sidecar built after fold-terminal handling.
            target_returns = np.asarray(panel.returns_1d, dtype=np.float32)
        elif self.execution_mode == "crypto_perpetual":
            target_returns = np.asarray(panel.returns_1d, dtype=np.float32)
            closes = np.asarray(panel.close_prices, dtype=np.float64)
            if closes.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "crypto_perpetual close prices must match tradable_mask [T,S]"
                )
            raw_price_returns = np.full(closes.shape, np.nan, dtype=np.float64)
            if panel.num_dates > 1:
                current = closes[:-1]
                following = closes[1:]
                consecutive = (
                    np.diff(np.asarray(panel.dates, dtype="datetime64[D]"))
                    == np.timedelta64(1, "D")
                )[:, None]
                valid_price = (
                    consecutive
                    & np.isfinite(current)
                    & (current > 0.0)
                    & np.isfinite(following)
                    & (following > 0.0)
                )
                raw_price_returns[:-1] = np.where(
                    valid_price,
                    np.log(following / current),
                    np.nan,
                )
            overnight_returns = raw_price_returns.astype(np.float32, copy=False)
        elif self.execution_mode == "tw_day_trade":
            if panel.intraday_returns is None:
                raise ValueError(
                    "tw_day_trade requires PanelData.intraday_returns; refusing to "
                    "substitute close-to-close returns"
                )
            if panel.day_trade_eligible_mask is None:
                raise ValueError(
                    "tw_day_trade requires a point-in-time "
                    "PanelData.day_trade_eligible_mask; current eligibility must "
                    "not be projected backward"
                )
            if (
                panel.day_trade_can_buy_open_mask is None
                or panel.day_trade_can_sell_open_mask is None
            ):
                raise ValueError(
                    "tw_day_trade requires point-in-time open-session buy/sell "
                    "masks; close-session masks must not be reused for the open"
                )
            target_returns = np.asarray(panel.intraday_returns)
            if panel.day_trade_minute_execution is not None:
                minute_execution = np.asarray(
                    panel.day_trade_minute_execution, dtype=np.float32
                )
                if (
                    minute_execution.ndim not in {3, 4}
                    or minute_execution.shape[:2] != panel.tradable_mask.shape
                ):
                    raise ValueError(
                        "PanelData.day_trade_minute_execution must have shape "
                        "[T,S,C] or [T,S,M,C]"
                    )
                # overnight_log_returns is an executor-only side channel for
                # tw_day_trade; it is never a model input.  Reusing this
                # existing windowed tensor path keeps the daily model ABI and
                # avoids copying a 3-D label through a second loader stack.
                overnight_returns = minute_execution
            elif self.day_trade_unlimited_margin_conversion:
                # Residual positions are real recurrent holdings.  Their next
                # decision starts after close[t-1] -> open[t] mark-to-market,
                # so the executor needs the causal gap component even though
                # the policy never receives this realised outcome tensor.
                overnight_returns, target_returns = (
                    _dual_session_return_components(panel)
                )
            day_trade_eligible = np.asarray(
                panel.day_trade_eligible_mask, dtype=bool
            )
            day_trade_short_open = (
                np.asarray(panel.day_trade_can_short_open_mask, dtype=bool)
                if panel.day_trade_can_short_open_mask is not None
                else np.zeros_like(day_trade_eligible, dtype=bool)
            )
            day_trade_can_buy_open = np.asarray(
                panel.day_trade_can_buy_open_mask, dtype=bool
            )
            day_trade_can_sell_open = np.asarray(
                panel.day_trade_can_sell_open_mask, dtype=bool
            )
            if target_returns.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.intraday_returns must match tradable_mask shape"
                )
            if day_trade_eligible.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.day_trade_eligible_mask must match tradable_mask shape"
                )
            if day_trade_short_open.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.day_trade_can_short_open_mask must match "
                    "tradable_mask shape"
                )
            if day_trade_can_buy_open.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.day_trade_can_buy_open_mask must match "
                    "tradable_mask shape"
                )
            if day_trade_can_sell_open.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.day_trade_can_sell_open_mask must match "
                    "tradable_mask shape"
                )
        elif carrying_execution:
            overnight_returns, target_returns = _dual_session_return_components(panel)
            if target_returns.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "dual-session return components must match tradable_mask shape"
                )
            if (
                panel.day_trade_can_buy_open_mask is None
                or panel.day_trade_can_sell_open_mask is None
            ):
                raise ValueError(
                    f"{self.execution_mode} requires explicit open-session "
                    "buy/sell masks; close-session masks cannot be reused"
                )
            day_trade_can_buy_open = np.asarray(
                panel.day_trade_can_buy_open_mask,
                dtype=bool,
            )
            day_trade_can_sell_open = np.asarray(
                panel.day_trade_can_sell_open_mask,
                dtype=bool,
            )
        else:
            target_returns = panel.returns_1d

        finite_target = np.isfinite(target_returns)
        close_tradable = panel.tradable_mask & finite_target
        if futures_execution:
            prior_alive = np.zeros_like(panel.alive_mask, dtype=bool)
            prior_alive[1:] = np.asarray(panel.alive_mask[:-1], dtype=bool)
            tradable = prior_alive
            close_tradable = (
                prior_alive & np.asarray(reference_valid, dtype=bool)[:, None]
            )
        elif futures_portfolio_execution:
            # The open[t] order is selected from rows completed through t-1.
            # Current open availability and the eventual next-open/own-close
            # holding label remain executor-only.
            prior_alive = np.zeros_like(panel.alive_mask, dtype=bool)
            prior_alive[1:] = np.asarray(panel.alive_mask[:-1], dtype=bool)
            tradable = prior_alive
            close_tradable = np.asarray(panel.tradable_mask, dtype=bool) & finite_target
        elif stock_context_futures_portfolio_execution:
            # The stock encoder receives only the complete t-1 cash universe.
            # Its mask must never be replaced by current futures availability,
            # which lives on a distinct 1,936-column executor axis.
            prior_alive = np.zeros_like(panel.alive_mask, dtype=bool)
            prior_alive[1:] = np.asarray(panel.alive_mask[:-1], dtype=bool)
            tradable = prior_alive
            close_tradable = np.asarray(panel.tradable_mask, dtype=bool) & finite_target
        elif stock_futures_day_trade_execution:
            # Contract existence is known from the preceding TAIFEX session and
            # is the only futures gate visible to the model. The declared
            # current entry price and the later close/exit bars and volume
            # support remain executor-only and may reduce a requested name to
            # zero without reallocating it.
            tradable = policy_eligible.copy()
            close_tradable = futures_executable & finite_target
        elif self.execution_mode == "crypto_perpetual":
            # Row t contains the prior UTC calendar day completed at 00:00;
            # its executor-only close_prices entry is the configured 00:00 or
            # legacy 00:05 Kline open. The prior
            # day's completed volume is observable at decision;
            # whether t->t+1 has a complete label is future information and
            # must never suppress one symbol from the policy/execution masks.
            tradable = np.asarray(panel.tradable_mask, dtype=bool).copy()
            # Policy eligibility and execution availability are distinct. A
            # feature-session gap can make a symbol ineligible for a new model
            # target while a real execution mark still lets the recurrent account
            # reduce or close an existing position. The explicit side masks
            # remain authoritative below; alive only prevents orders without
            # a current valuation mark.
            close_tradable = np.asarray(panel.alive_mask, dtype=bool).copy()
        elif day_trade_eligible is not None:
            close_tradable = close_tradable & day_trade_eligible
            # The policy universe is exact-session official eligibility, as
            # in live.signal_engine. A configured observed opening-gap input
            # does not make current/future fill availability a token mask.
            # Signed price/limit/liquidity gates are executor-only and must not
            # renormalize cross-stock attention or L1 policy allocations.
            tradable = day_trade_eligible.copy()
        elif carrying_execution:
            # The cash signal is committed before session-t close.  Its outer
            # cross-sectional mask may therefore use only the last completed
            # session's known universe, never whether close[t] traded or the
            # close[t]->close[t+1] label exists.  Current-close side masks below
            # remain executor-only, and an active non-finite valuation is
            # rejected by the recurrent ledger rather than pre-filtered with
            # future information.
            prior_alive = np.zeros_like(panel.alive_mask, dtype=bool)
            prior_alive[1:] = np.asarray(panel.alive_mask[:-1], dtype=bool)
            tradable = prior_alive
            if panel.overnight_1325_available is not None:
                if self.execution_mode != "tw_overnight":
                    raise ValueError("13:25 information is only valid for tw_overnight")
                available = np.asarray(panel.overnight_1325_available, dtype=bool)
                if available.shape != tradable.shape:
                    raise ValueError("13:25 availability must match the full panel")
                tradable = tradable & available
            # At close[t], quote/limit availability is observable, while the
            # close[t]->next-session valuation label is not.  Side execution
            # masks must therefore use the raw current-session trading mask,
            # never ``finite_target`` (which is future information).
            close_tradable = np.asarray(panel.tradable_mask, dtype=bool)
        else:
            tradable = close_tradable
        if futures_execution:
            benchmark_values = np.asarray(
                market.reference_rolling_buy_hold_log_returns(reference_product),
                dtype=np.float32,
            )
        elif stock_futures_day_trade_execution:
            assert stock_futures_daily is not None
            benchmark_values = np.asarray(
                stock_futures_daily.benchmark_log_returns,
                dtype=np.float32,
            )
            if benchmark_values.shape != (panel.num_dates,):
                raise ValueError(
                    "stock-futures benchmark must contain one value per panel date"
                )
        elif stock_context_futures_portfolio_execution:
            assert stock_context_futures_daily is not None
            benchmark_values = np.asarray(
                stock_context_futures_daily.benchmark_log_returns,
                dtype=np.float32,
            )
            if benchmark_values.shape != (panel.num_dates,):
                raise ValueError(
                    "all-futures benchmark must contain one value per stock date"
                )
        elif self.execution_mode == "tw_day_trade" or carrying_execution:
            # A session-t day trade is held from open[t] to close[t].  Its
            # buy-and-hold comparator must cover the same wall-clock session:
            # adjusted close[t-1] to adjusted close[t].  Panel benchmark labels
            # are forward returns close[t] -> close[t+1], so shift them by one
            # row instead of comparing with a future session or an unrelated
            # cross-sectional average of intraday returns.
            benchmark_values = np.zeros(panel.num_dates, dtype=np.float32)
            if panel.num_dates > 1:
                benchmark_values[1:] = np.nan_to_num(
                    np.asarray(panel.benchmark_returns[:-1], dtype=np.float32),
                    nan=0.0,
                    posinf=0.0,
                    neginf=0.0,
                )
        else:
            benchmark_values = panel.benchmark_returns.astype(np.float32, copy=False)
        force_exit = (
            panel.force_exit_mask
            if panel.force_exit_mask is not None
            else np.zeros_like(tradable, dtype=bool)
        )
        if futures_execution:
            force_exit = np.zeros_like(tradable, dtype=bool)
        elif stock_futures_day_trade_execution:
            force_exit = np.zeros_like(tradable, dtype=bool)
        elif self.execution_mode == "crypto_perpetual":
            force_exit = np.asarray(force_exit, dtype=bool).copy()
            force_exit |= _crypto_lifecycle_force_exit_mask(
                panel.alive_mask,
                finite_target,
            )
        if self.date_indices.size == 0:
            valid_indices = self.date_indices
            if not allow_empty:
                raise ValueError("Fold has no dates after split filtering.")
        else:
            # Real Taiwan execution uses close-complete information through
            # t-1.  The opt-in day-trade open-gap channel is stored on that row
            # but represents only the already-observed open[t] quote.  Naive
            # preserves the historical same-row feature contract.
            feature_lag = execution_feature_lag(self.execution_mode)
            if self.lookback_context == "panel_history":
                # Targets, returns, masks, ledger state, and metrics still begin
                # at the split boundary. Only the causal feature window may read
                # earlier global panel rows.
                min_valid_idx = self.lookback - 1 + feature_lag - self.feature_row_offset
            else:
                fold_start_idx = int(self.date_indices[0])
                min_valid_idx = fold_start_idx + self.lookback - 1 + feature_lag
            valid_indices = self.date_indices[self.date_indices >= min_valid_idx]
            if valid_indices.size > 0 and futures_execution:
                executable = (
                    tradable[valid_indices].any(axis=1)
                    & np.asarray(reference_valid, dtype=bool)[valid_indices]
                )
                valid_indices = valid_indices[executable]
            elif valid_indices.size > 0 and self.execution_mode == "naive":
                executable_or_terminal = tradable[valid_indices].any(
                    axis=1
                ) | force_exit[valid_indices].any(axis=1)
                valid_indices = valid_indices[executable_or_terminal]
            elif valid_indices.size > 0 and self.execution_mode == "crypto_perpetual":
                # Remove only a globally unfinished trailing research period.
                # An all-symbol gap inside the owned timeline must remain: an
                # active account cannot jump over an unvalued day, so the
                # recurrent ledger must see the missing marks and fail closed.
                measurable_period = finite_target[valid_indices].any(axis=1)
                force_terminal = force_exit[valid_indices].any(axis=1)
                retained_rows = valid_indices.size
                while (
                    retained_rows > 0
                    and not measurable_period[retained_rows - 1]
                    and not force_terminal[retained_rows - 1]
                ):
                    retained_rows -= 1
                valid_indices = valid_indices[:retained_rows]
            elif valid_indices.size > 0 and futures_portfolio_execution:
                executable_or_terminal = close_tradable[valid_indices].any(
                    axis=1
                ) | force_exit[valid_indices].any(axis=1)
                valid_indices = valid_indices[executable_or_terminal]
            elif (
                valid_indices.size > 0
                and stock_context_futures_portfolio_execution
            ):
                assert stock_context_futures_daily is not None
                assert stock_context_futures_liquidation is not None
                if futures_account_source is not None:
                    margin_sessions = futures_account_source.decision_session_mask
                    if margin_sessions is not None:
                        # No-fill days still settle; use the same pinned
                        # session admission that defines this release.
                        executable_or_terminal = margin_sessions[valid_indices]
                    else:
                        futures_executable = futures_account_source.decision_execution[..., 1].numpy() > .5
                        executable_or_terminal = futures_executable[valid_indices].any(axis=1) | (
                            stock_context_futures_liquidation[valid_indices].any(axis=1))
                else:
                    futures_executable = np.asarray(
                        stock_context_futures_daily.executable_mask, dtype=bool
                    )
                    executable_or_terminal = futures_executable[valid_indices].any(
                        axis=1
                    ) | stock_context_futures_liquidation[valid_indices].any(axis=1)
                    intraday_sessions = getattr(stock_context_futures_daily, "intraday_session_mask", None)
                    if intraday_sessions is not None:
                        # Calendar/source admission owns row selection. A future
                        # minute with no fill must still contribute a cash day.
                        executable_or_terminal = np.asarray(intraday_sessions, dtype=bool)[valid_indices]
                    margin_sessions = getattr(stock_context_futures_daily, "margin_session_mask", None)
                    if margin_sessions is not None:
                        # No-fill days still settle and can generate margin calls.
                        executable_or_terminal = np.asarray(margin_sessions, dtype=bool)[valid_indices]
                valid_indices = valid_indices[executable_or_terminal]
            elif (valid_indices.size > 0 and stock_futures_day_trade_execution
                  and self.execution_mode != MINUTE_MODE):
                valid_indices = valid_indices[
                    close_tradable[valid_indices].any(axis=1)
                ]
            # Scheduled minute execution retains verified no-fill sessions.
            # Future entry capacity cannot remove a decision day or inflate
            # annualized returns by dropping its zero-return account row.
        if stock_futures_day_trade_execution and self.execution_mode == MINUTE_MODE:
            quarantine = tuple(getattr(stock_futures_daily, 'quarantined_decision_dates', ()))
            if quarantine:
                # Explicit source-quality quarantine removes decision labels,
                # never stock feature dates or rolling lookback context.
                valid_indices = valid_indices[~np.isin(
                    np.asarray(panel.dates, dtype='datetime64[D]')[valid_indices],
                    np.asarray(quarantine, dtype='datetime64[D]'))]
        self.valid_indices = valid_indices

        if futures_portfolio_execution and self.valid_indices.size > 0:
            # Contract-expiry/rank-change rows are source facts.  A fold end is
            # an additional research-horizon liquidation so evaluation never
            # omits the cost of closing an otherwise carryable final position.
            force_exit = np.asarray(force_exit, dtype=bool).copy()
            force_exit[int(self.valid_indices[-1]), :] = True

        if panel.overnight_1325_available is not None and self.valid_indices.size > 0:
            # Keep the final opening liquidation, but submit no closing entry
            # whose next-session outcome lies outside this owned split.
            tradable = tradable.copy()
            tradable[int(self.valid_indices[-1]), :] = False

        if stock_context_futures_portfolio_execution:
            assert stock_context_futures_daily is not None
            assert stock_context_futures_liquidation is not None
            # A margin account reports official settlement NAV and residual
            # whole contracts at a sample boundary. That boundary is not a
            # broker liquidation order: a failed synthetic exit must not turn
            # a solvent marked account into absorbing default. Preserve the
            # historical forced-close convention for notional experiments.
            if (self.valid_indices.size > 0
                    and not getattr(stock_context_futures_daily, "margin_contract_version", 0)):
                stock_context_futures_liquidation[
                    int(self.valid_indices[-1]), :
                ] = True
            if futures_account_source is None:
                overnight_returns = stock_context_futures_daily.execution_tensor(
                    must_liquidate_mask=stock_context_futures_liquidation
                )
            else:
                # The runtime owns one packed tape shared by every dated split.
                # It was hashed after packing the source liquidation mask;
                # sample-end synthetic liquidation is prohibited for this ABI.
                if not getattr(stock_context_futures_daily, "margin_contract_version", 0):
                    raise ValueError("dated futures execution requires a margin account")
                overnight_returns = None

        if futures_execution:
            if self.valid_indices.size > 0:
                if futures_benchmark_valid is None:
                    raise RuntimeError("rolling futures benchmark validity is missing")
                invalid_benchmark = self.valid_indices[
                    ~futures_benchmark_valid[self.valid_indices]
                ]
                if invalid_benchmark.size > 0:
                    examples = ", ".join(
                        str(panel.dates[int(index)]) for index in invalid_benchmark[:5]
                    )
                    raise ValueError(
                        f"{self.execution_mode} requires a finite rolling TX "
                        "buy-and-hold benchmark for every executable row; missing "
                        f"rows={int(invalid_benchmark.size)}, examples={examples}"
                    )
            benchmark_values = np.nan_to_num(
                benchmark_values,
                nan=0.0,
                posinf=0.0,
                neginf=0.0,
            )

        if len(self.valid_indices) == 0 and not allow_empty:
            scope = "panel" if self.lookback_context == "panel_history" else "split"
            raise ValueError(
                f"Fold has insufficient data: {scope} history for lookback={self.lookback}. "
                f"Need at least {self.lookback} causal feature dates."
            )

        if self.execution_mode == "naive":
            returns = np.nan_to_num(
                target_returns,
                nan=0.0,
                posinf=0.0,
                neginf=0.0,
                copy=True,
            ).astype(np.float32, copy=False)
        else:
            # The Taiwan ledgers sanitize only inactive cells internally and
            # fail closed when a held/executed asset has no finite valuation.
            # Replacing every missing label with zero here would fabricate a
            # flat return for an existing cash holding and defeat that check.
            returns = np.asarray(target_returns, dtype=np.float32)
        if panel.can_buy_mask is None or panel.can_sell_mask is None:
            raise ValueError(
                "PanelData must provide can_buy_mask and can_sell_mask; no-fallback dataset path "
                "does not infer side masks from tradable_mask"
            )
        can_buy = np.asarray(panel.can_buy_mask, dtype=bool) & close_tradable
        can_sell = np.asarray(panel.can_sell_mask, dtype=bool) & close_tradable
        if futures_execution:
            # These are executor gates for the single futures exposure. Stock
            # limit masks are model features only and never gate TX/MTX/TMF.
            can_buy = close_tradable.copy()
            can_sell = close_tradable.copy()
        elif stock_futures_day_trade_execution:
            # Cash-stock price limits and short-sale rules do not govern a
            # futures contract. Both directions require the same observed
            # positive-volume entry (and a close for legacy daily modes).
            can_buy = close_tradable.copy()
            can_sell = close_tradable.copy()
        raw_short_capacity = getattr(panel, "short_capacity_shares", None)
        if raw_short_capacity is None:
            short_capacity_shares: np.ndarray | None = None
        else:
            raw_capacity_values = np.asarray(raw_short_capacity)
            if raw_capacity_values.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.short_capacity_shares must match tradable_mask shape"
                )
            if raw_capacity_values.dtype.kind in {"i", "u"}:
                if (
                    raw_capacity_values.dtype.kind == "i"
                    and bool((raw_capacity_values < 0).any())
                ) or (
                    raw_capacity_values.dtype.kind == "u"
                    and raw_capacity_values.size > 0
                    and int(raw_capacity_values.max()) > np.iinfo(np.int64).max
                ):
                    raise ValueError(
                        "PanelData.short_capacity_shares must contain non-negative "
                        "integer shares or NaN for missing evidence"
                    )
                # Keep the official integer oracle exact.  Converting int64
                # shares through float64 first would silently round values
                # above 2**53 before the notional multiplication.
                short_capacity_shares = raw_capacity_values.astype(
                    np.int64,
                    copy=False,
                )
            else:
                try:
                    capacity_values = np.asarray(
                        raw_short_capacity,
                        dtype=np.float64,
                    )
                except (TypeError, ValueError) as exc:
                    raise ValueError(
                        "PanelData.short_capacity_shares must be numeric"
                    ) from exc
                finite_capacity = np.isfinite(capacity_values)
                invalid_capacity = np.isinf(capacity_values) | (
                    finite_capacity
                    & (
                        (capacity_values < 0.0)
                        | (capacity_values != np.floor(capacity_values))
                        | (capacity_values >= float(2**63))
                    )
                )
                if bool(invalid_capacity.any()):
                    raise ValueError(
                        "PanelData.short_capacity_shares must contain non-negative "
                        "integer shares or NaN for missing evidence"
                    )
                short_capacity_shares = np.zeros(
                    panel.tradable_mask.shape,
                    dtype=np.int64,
                )
                short_capacity_shares[finite_capacity] = capacity_values[
                    finite_capacity
                ].astype(np.int64, copy=False)

        official_short_margin_floor = official_tw_short_initial_margin_rates(
            panel.dates
        )
        if official_short_margin_floor.shape != (panel.num_dates,):
            raise ValueError(
                "official short-margin schedule must match PanelData.dates"
            )
        official_short_margin_floor = official_short_margin_floor.astype(
            np.float32,
            copy=False,
        )
        raw_short_margin_rate = getattr(panel, "short_margin_rate", None)
        if raw_short_margin_rate is None:
            short_margin_rate: np.ndarray | None = None
        else:
            try:
                short_margin_rate_values = np.asarray(
                    raw_short_margin_rate,
                    dtype=np.float64,
                )
            except (TypeError, ValueError) as exc:
                raise ValueError("PanelData.short_margin_rate must be numeric") from exc
            if short_margin_rate_values.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.short_margin_rate must match tradable_mask shape"
                )
            if bool(
                (
                    np.isinf(short_margin_rate_values)
                    | (
                        np.isfinite(short_margin_rate_values)
                        & (short_margin_rate_values < 0.0)
                    )
                ).any()
            ):
                raise ValueError(
                    "PanelData.short_margin_rate must be non-negative or NaN"
                )
            floor_by_date = official_short_margin_floor[:, None]
            short_margin_rate = np.maximum(
                np.where(
                    np.isnan(short_margin_rate_values),
                    floor_by_date,
                    short_margin_rate_values,
                ),
                floor_by_date,
            ).astype(
                np.float32,
                copy=False,
            )
        can_short_open = (
            np.asarray(panel.can_short_open_mask, dtype=bool)
            if panel.can_short_open_mask is not None
            else np.zeros_like(can_sell, dtype=bool)
            if carrying_execution
            else can_sell.copy()
        )
        can_short_open_open = (
            np.asarray(panel.can_short_open_open_mask, dtype=bool)
            if panel.can_short_open_open_mask is not None
            else np.zeros_like(can_sell, dtype=bool)
        )
        if can_short_open.shape != panel.tradable_mask.shape:
            raise ValueError(
                "PanelData.can_short_open_mask must match tradable_mask shape"
            )
        if can_short_open_open.shape != panel.tradable_mask.shape:
            raise ValueError(
                "PanelData.can_short_open_open_mask must match tradable_mask shape"
            )
        if carrying_execution:
            assert day_trade_can_sell_open is not None
            # The two auctions have distinct point-in-time execution facts.
            # In particular, never use can_sell (which may include close[t]'s
            # realized limit state) to decide whether an open[t] short fills.
            can_short_open = can_short_open & can_sell
            can_short_open_open = can_short_open_open & day_trade_can_sell_open
            # Eligibility and demonstrated broker inventory are distinct.
            # The default contract requires both; an explicit no-capacity-limit
            # counterfactual keeps the receipt-backed eligibility mask while a
            # one-share sentinel preserves tensor shape until the trainer
            # replaces capacity with its non-binding execution value.
            if not self.short_capacity_limit_enabled:
                short_capacity_shares = np.where(
                    can_short_open | can_short_open_open,
                    np.ones_like(can_sell, dtype=np.int64),
                    np.zeros_like(can_sell, dtype=np.int64),
                )
            elif short_capacity_shares is None:
                can_short_open = np.zeros_like(can_sell, dtype=bool)
                can_short_open_open = np.zeros_like(can_sell, dtype=bool)
            else:
                capacity_available = short_capacity_shares > 0
                can_short_open = can_short_open & capacity_available
                can_short_open_open = can_short_open_open & capacity_available
        short_capacity_notional: np.ndarray | None = None
        if short_capacity_shares is not None:
            close_prices = np.asarray(panel.close_prices, dtype=np.float64)
            if close_prices.shape != panel.tradable_mask.shape:
                raise ValueError(
                    "PanelData.close_prices must match tradable_mask shape"
                )
            valid_capacity_price = np.zeros(
                panel.tradable_mask.shape,
                dtype=bool,
            )
            capacity_notional_f64 = np.zeros(
                panel.tradable_mask.shape,
                dtype=np.float64,
            )
            if carrying_execution:
                # Both session-t phases size the shared official inventory from
                # the latest completed mark.  close[t] does not exist when an
                # open[t] order is chosen, so using it here would leak future
                # information into the opening capacity ceiling.
                if panel.num_dates > 1:
                    reference_prices = close_prices[:-1]
                    reference_shares = short_capacity_shares[1:]
                    valid_reference = (
                        (reference_shares > 0)
                        & np.isfinite(reference_prices)
                        & (reference_prices > 0.0)
                    )
                    valid_capacity_price[1:] = valid_reference
                    np.multiply(
                        reference_shares,
                        reference_prices,
                        out=capacity_notional_f64[1:],
                        where=valid_reference,
                    )
            else:
                # The observed-open policy values point-in-time inventory at
                # open[t].  close[t] is an outcome and must never size the
                # opening short-capacity feature.
                decision_prices = (
                    np.asarray(panel.open_prices, dtype=np.float64)
                    if self.execution_mode == "tw_day_trade"
                    and panel.open_prices is not None
                    else close_prices
                )
                valid_capacity_price = (
                    (short_capacity_shares > 0)
                    & np.isfinite(decision_prices)
                    & (decision_prices > 0.0)
                )
                np.multiply(
                    short_capacity_shares,
                    decision_prices,
                    out=capacity_notional_f64,
                    where=valid_capacity_price,
                )
            valid_capacity_notional = (
                valid_capacity_price
                & np.isfinite(capacity_notional_f64)
                & (capacity_notional_f64 <= np.finfo(np.float32).max)
            )
            short_capacity_notional = np.where(
                valid_capacity_notional,
                capacity_notional_f64,
                0.0,
            ).astype(np.float32, copy=False)
        if day_trade_eligible is not None:
            # Sell-first permission is a dedicated point-in-time rule tensor;
            # the generic short mask contains close-session tradability and
            # would leak the label into the opening decision.
            assert day_trade_can_sell_open is not None
            can_short_open = (
                np.asarray(day_trade_short_open, dtype=bool)
                & day_trade_eligible
                & day_trade_can_sell_open
            )
            can_short_open_open = can_short_open.copy()
        force_short_cover = (
            panel.force_short_cover_mask
            if panel.force_short_cover_mask is not None
            else np.zeros_like(tradable, dtype=bool)
        )
        if futures_execution:
            force_short_cover = np.zeros_like(tradable, dtype=bool)
        # build_panel sanitizes feature NaN/inf values before caching.  Re-running
        # torch.nan_to_num here would duplicate the full panel for every split.
        feature_source = panel.features if history is None else history.features
        if getattr(feature_source, "_stockagent_factorized_features", False):
            self.features_t = feature_source.as_torch()
        else:
            features = feature_source.astype(np.float32, copy=False)
            if not features.flags.c_contiguous:
                features = np.ascontiguousarray(features)
            self.features_t = torch.from_numpy(features)
        self.future_log_returns_t = torch.from_numpy(returns)
        if futures_account_source is not None:
            self.overnight_log_returns_t = futures_account_source.decision_execution
        else:
            self.overnight_log_returns_t = torch.from_numpy(
                np.asarray(overnight_returns, dtype=np.float32)
            )
        self.derivative_candidate_features_t = (
            None
            if derivative_candidate_features is None
            else torch.from_numpy(derivative_candidate_features)
        )
        self.derivative_candidate_mask_t = (
            None
            if derivative_candidate_mask is None
            else torch.from_numpy(derivative_candidate_mask)
        )
        self.volume_notional_t: torch.Tensor | None = None
        if bool(include_volume_notional):
            if stock_futures_day_trade_execution:
                assert stock_futures_daily is not None
                volume_notional = np.asarray(
                    stock_futures_daily.prior_volume_notional,
                    dtype=np.float32,
                )
                if volume_notional.shape != panel.tradable_mask.shape:
                    raise ValueError(
                        "stock-futures prior-volume notional must match [T,S]"
                    )
                if np.any(
                    ~np.isfinite(volume_notional) | (volume_notional < 0.0)
                ):
                    raise ValueError(
                        "stock-futures prior-volume notional must be finite and "
                        "non-negative"
                    )
                self.volume_notional_t = torch.from_numpy(volume_notional)
            else:
                daily_volumes = getattr(panel, "daily_volumes", None)
            if not stock_futures_day_trade_execution and daily_volumes is None:
                fill = 0.0 if self.execution_mode != "naive" else np.inf
                volume_notional = np.full_like(
                    panel.close_prices,
                    fill,
                    dtype=np.float32,
                )
            elif not stock_futures_day_trade_execution:
                daily_volumes_arr = np.asarray(daily_volumes, dtype=np.float32)
                if execution_feature_lag(self.execution_mode) > 0:
                    # A fill at today's open or close cannot be sized from the
                    # eventual full-session volume (which includes the closing
                    # auction). Use the last completed session's shares as the
                    # causal reference.
                    causal_volumes = np.zeros_like(daily_volumes_arr)
                    causal_volumes[1:] = daily_volumes_arr[:-1]
                    daily_volumes_arr = np.where(
                        np.isfinite(causal_volumes) & (causal_volumes >= 0.0),
                        causal_volumes,
                        0.0,
                    )
                if carrying_execution:
                    # Preserve the capacity as prior-close-valued,
                    # share-equivalent inventory. The dual-session executor
                    # revalues the same remaining shares at OPEN and CLOSE,
                    # preventing both close[t] leakage and price-dependent
                    # over/under-filling across the two auctions.
                    price_source = np.zeros_like(
                        panel.close_prices,
                        dtype=np.float32,
                    )
                    price_source[1:] = panel.close_prices[:-1]
                else:
                    price_source = (
                        panel.open_prices
                        if self.execution_mode == "tw_day_trade"
                        and panel.open_prices is not None
                        else panel.close_prices
                    )
                prices_arr = np.asarray(price_source, dtype=np.float32)
                if self.execution_mode in {"naive", "crypto_perpetual"}:
                    volume_notional = (daily_volumes_arr * prices_arr).astype(
                        np.float32,
                        copy=False,
                    )
                else:
                    # Taiwan execution must fail closed when either the causal
                    # share reference or its valuation mark is unavailable.
                    # In particular, 0 * NaN must remain a zero capacity rather
                    # than becoming NaN and later being interpreted as an
                    # unbounded fill ceiling.
                    valid_notional = (
                        np.isfinite(daily_volumes_arr)
                        & (daily_volumes_arr >= 0.0)
                        & np.isfinite(prices_arr)
                        & (prices_arr > 0.0)
                    )
                    volume_notional = np.zeros_like(
                        daily_volumes_arr,
                        dtype=np.float32,
                    )
                    np.multiply(
                        daily_volumes_arr,
                        prices_arr,
                        out=volume_notional,
                        where=valid_notional,
                    )
            if not stock_futures_day_trade_execution:
                self.volume_notional_t = torch.from_numpy(volume_notional)
        self.tradable_mask_t = torch.from_numpy(tradable)
        self.can_buy_mask_t = torch.from_numpy(can_buy)
        self.can_sell_mask_t = torch.from_numpy(can_sell)
        self.can_short_open_mask_t = torch.from_numpy(can_short_open)
        self.can_short_open_open_mask_t = torch.from_numpy(can_short_open_open)
        self.short_capacity_shares_t = (
            torch.zeros((), dtype=torch.int64).expand(panel.tradable_mask.shape)
            if short_capacity_shares is None
            else torch.from_numpy(short_capacity_shares)
        )
        self.short_capacity_notional_t = (
            torch.zeros((), dtype=torch.float32).expand(panel.tradable_mask.shape)
            if short_capacity_notional is None
            else torch.from_numpy(short_capacity_notional)
        )
        self.short_margin_rate_t = (
            torch.from_numpy(official_short_margin_floor)
            .view(panel.num_dates, 1)
            .expand(panel.tradable_mask.shape)
            if short_margin_rate is None
            else torch.from_numpy(short_margin_rate)
        )
        self.force_short_cover_mask_t = torch.from_numpy(force_short_cover)
        self.force_exit_mask_t = torch.from_numpy(force_exit)
        self.benchmark_t = torch.from_numpy(benchmark_values)
        self.session_advance_mask_t = torch.ones(panel.num_dates, dtype=torch.bool)
        rebate_month_ids, rebate_payment_eligible = commission_rebate_calendar(
            panel.dates
        )
        self.session_month_ids_t = torch.from_numpy(rebate_month_ids)
        self.commission_rebate_payment_eligible_mask_t = torch.from_numpy(
            rebate_payment_eligible
        )
        self.day_trade_eligible_mask_t = (
            None if day_trade_eligible is None else torch.from_numpy(day_trade_eligible)
        )
        self.day_trade_can_buy_open_mask_t = (
            None
            if day_trade_can_buy_open is None
            else torch.from_numpy(day_trade_can_buy_open)
        )
        self.day_trade_can_sell_open_mask_t = (
            None
            if day_trade_can_sell_open is None
            else torch.from_numpy(day_trade_can_sell_open)
        )
        self.unresolved_corporate_action_mask_t = (
            None
            if unresolved_corporate_action is None
            else torch.from_numpy(unresolved_corporate_action)
        )
        self.cash_dividend_yield_t = (
            None
            if cash_dividend_yield is None
            else torch.from_numpy(cash_dividend_yield)
        )
        self.cash_dividend_payment_delay_sessions_t = (
            None
            if cash_dividend_delay is None
            else torch.from_numpy(cash_dividend_delay)
        )

    def __len__(self) -> int:
        return int(self.valid_indices.size)

    def __getitem__(self, index: int) -> dict[str, torch.Tensor]:
        date_idx = int(self.valid_indices[index])
        feature_end = date_idx + self.feature_row_offset + 1 - execution_feature_lag(self.execution_mode)
        start_idx = feature_end - self.lookback
        sample = {
            "x": self.features_t[start_idx:feature_end],
            "future_log_returns": self.future_log_returns_t[date_idx],
            "overnight_log_returns": self.overnight_log_returns_t[date_idx],
            **(
                {}
                if self.derivative_candidate_features_t is None
                else {
                    "derivative_panel_index": torch.as_tensor(date_idx, dtype=torch.long),
                    "derivative_candidate_features": (
                        self.derivative_candidate_features_t[date_idx]
                    ),
                    "derivative_candidate_mask": (
                        self.derivative_candidate_mask_t[date_idx]
                    ),
                }
            ),
            "tradable_mask": self.tradable_mask_t[date_idx],
            "can_buy_mask": self.can_buy_mask_t[date_idx],
            "can_sell_mask": self.can_sell_mask_t[date_idx],
            "can_short_open_mask": self.can_short_open_mask_t[date_idx],
            "can_short_open_open_mask": self.can_short_open_open_mask_t[date_idx],
            "short_capacity_shares": self.short_capacity_shares_t[date_idx],
            "short_capacity_notional": self.short_capacity_notional_t[date_idx],
            "short_margin_rate": self.short_margin_rate_t[date_idx],
            "force_short_cover_mask": self.force_short_cover_mask_t[date_idx],
            "force_exit_mask": self.force_exit_mask_t[date_idx],
            "benchmark": self.benchmark_t[date_idx],
            "session_advance_mask": self.session_advance_mask_t[date_idx],
            "session_month_ids": self.session_month_ids_t[date_idx],
            "commission_rebate_payment_eligible_mask": (
                self.commission_rebate_payment_eligible_mask_t[date_idx]
            ),
        }
        if self.volume_notional_t is not None:
            sample["volume_notional"] = self.volume_notional_t[date_idx]
        if self.day_trade_eligible_mask_t is not None:
            sample["day_trade_eligible_mask"] = self.day_trade_eligible_mask_t[date_idx]
        if self.day_trade_can_buy_open_mask_t is not None:
            sample["day_trade_can_buy_open_mask"] = self.day_trade_can_buy_open_mask_t[
                date_idx
            ]
        if self.day_trade_can_sell_open_mask_t is not None:
            sample["day_trade_can_sell_open_mask"] = (
                self.day_trade_can_sell_open_mask_t[date_idx]
            )
        if self.unresolved_corporate_action_mask_t is not None:
            sample["unresolved_corporate_action_mask"] = (
                self.unresolved_corporate_action_mask_t[date_idx]
            )
        if self.cash_dividend_yield_t is not None:
            sample["cash_dividend_yield"] = self.cash_dividend_yield_t[date_idx]
            sample["cash_dividend_payment_delay_sessions"] = (
                self.cash_dividend_payment_delay_sessions_t[date_idx]
            )
        return sample


def collate_batch(
    samples: list[dict[str, torch.Tensor]],
    batch_size: int | None = None,
) -> dict[str, torch.Tensor]:
    if batch_size is None or len(samples) >= batch_size:
        batch = {
            "x": torch.stack([s["x"] for s in samples]),
            "future_log_returns": torch.stack(
                [s["future_log_returns"] for s in samples]
            ),
            "overnight_log_returns": torch.stack(
                [s["overnight_log_returns"] for s in samples]
            ),
            "tradable_mask": torch.stack([s["tradable_mask"] for s in samples]),
            "can_buy_mask": torch.stack([s["can_buy_mask"] for s in samples]),
            "can_sell_mask": torch.stack([s["can_sell_mask"] for s in samples]),
            "can_short_open_mask": torch.stack(
                [s["can_short_open_mask"] for s in samples]
            ),
            "can_short_open_open_mask": torch.stack(
                [s["can_short_open_open_mask"] for s in samples]
            ),
            "short_capacity_shares": torch.stack(
                [s["short_capacity_shares"] for s in samples]
            ),
            "short_capacity_notional": torch.stack(
                [s["short_capacity_notional"] for s in samples]
            ),
            "short_margin_rate": torch.stack([s["short_margin_rate"] for s in samples]),
            "force_short_cover_mask": torch.stack(
                [s["force_short_cover_mask"] for s in samples]
            ),
            "force_exit_mask": torch.stack([s["force_exit_mask"] for s in samples]),
            "benchmark": torch.stack([s["benchmark"] for s in samples]),
            "session_advance_mask": torch.stack(
                [s["session_advance_mask"] for s in samples]
            ),
            "session_month_ids": torch.stack([s["session_month_ids"] for s in samples]),
            "commission_rebate_payment_eligible_mask": torch.stack(
                [s["commission_rebate_payment_eligible_mask"] for s in samples]
            ),
            "sample_mask": torch.ones(len(samples), dtype=torch.bool),
        }
        if "volume_notional" in samples[0]:
            batch["volume_notional"] = torch.stack(
                [s["volume_notional"] for s in samples]
            )
        if "derivative_panel_index" in samples[0]:
            batch["derivative_panel_index"] = torch.stack([s["derivative_panel_index"] for s in samples])
        if "derivative_candidate_features" in samples[0]:
            batch["derivative_candidate_features"] = torch.stack(
                [s["derivative_candidate_features"] for s in samples]
            )
            batch["derivative_candidate_mask"] = torch.stack(
                [s["derivative_candidate_mask"] for s in samples]
            )
        if "day_trade_eligible_mask" in samples[0]:
            batch["day_trade_eligible_mask"] = torch.stack(
                [s["day_trade_eligible_mask"] for s in samples]
            )
        if "day_trade_can_buy_open_mask" in samples[0]:
            batch["day_trade_can_buy_open_mask"] = torch.stack(
                [s["day_trade_can_buy_open_mask"] for s in samples]
            )
        if "day_trade_can_sell_open_mask" in samples[0]:
            batch["day_trade_can_sell_open_mask"] = torch.stack(
                [s["day_trade_can_sell_open_mask"] for s in samples]
            )
        if "unresolved_corporate_action_mask" in samples[0]:
            batch["unresolved_corporate_action_mask"] = torch.stack(
                [s["unresolved_corporate_action_mask"] for s in samples]
            )
        if "cash_dividend_yield" in samples[0]:
            batch["cash_dividend_yield"] = torch.stack(
                [s["cash_dividend_yield"] for s in samples]
            )
            batch["cash_dividend_payment_delay_sessions"] = torch.stack(
                [s["cash_dividend_payment_delay_sessions"] for s in samples]
            )
        return batch

    pad_count = batch_size - len(samples)
    template = samples[0]

    def _pad_tensor_list(name: str) -> torch.Tensor:
        values = [s[name] for s in samples]
        padding = [torch.zeros_like(template[name]) for _ in range(pad_count)]
        return torch.stack(values + padding)

    batch = {
        "x": _pad_tensor_list("x"),
        "future_log_returns": _pad_tensor_list("future_log_returns"),
        "overnight_log_returns": _pad_tensor_list("overnight_log_returns"),
        "tradable_mask": _pad_tensor_list("tradable_mask"),
        "can_buy_mask": _pad_tensor_list("can_buy_mask"),
        "can_sell_mask": _pad_tensor_list("can_sell_mask"),
        "can_short_open_mask": _pad_tensor_list("can_short_open_mask"),
        "can_short_open_open_mask": _pad_tensor_list("can_short_open_open_mask"),
        "short_capacity_shares": _pad_tensor_list("short_capacity_shares"),
        "short_capacity_notional": _pad_tensor_list("short_capacity_notional"),
        "short_margin_rate": torch.stack(
            [s["short_margin_rate"] for s in samples]
            + [
                torch.full_like(template["short_margin_rate"], float("nan"))
                for _ in range(pad_count)
            ]
        ),
        "force_short_cover_mask": _pad_tensor_list("force_short_cover_mask"),
        "force_exit_mask": _pad_tensor_list("force_exit_mask"),
        "benchmark": _pad_tensor_list("benchmark"),
        "session_advance_mask": _pad_tensor_list("session_advance_mask"),
        "session_month_ids": _pad_tensor_list("session_month_ids"),
        "commission_rebate_payment_eligible_mask": _pad_tensor_list(
            "commission_rebate_payment_eligible_mask"
        ),
        "sample_mask": torch.tensor(
            [True] * len(samples) + [False] * pad_count, dtype=torch.bool
        ),
    }
    if "volume_notional" in template:
        batch["volume_notional"] = _pad_tensor_list("volume_notional")
    if "derivative_panel_index" in template:
        batch["derivative_panel_index"] = _pad_tensor_list("derivative_panel_index")
    if "derivative_candidate_features" in template:
        batch["derivative_candidate_features"] = _pad_tensor_list(
            "derivative_candidate_features"
        )
        batch["derivative_candidate_mask"] = _pad_tensor_list(
            "derivative_candidate_mask"
        ).to(dtype=torch.bool)
    if "day_trade_eligible_mask" in template:
        batch["day_trade_eligible_mask"] = _pad_tensor_list("day_trade_eligible_mask")
    if "day_trade_can_buy_open_mask" in template:
        batch["day_trade_can_buy_open_mask"] = _pad_tensor_list(
            "day_trade_can_buy_open_mask"
        )
    if "day_trade_can_sell_open_mask" in template:
        batch["day_trade_can_sell_open_mask"] = _pad_tensor_list(
            "day_trade_can_sell_open_mask"
        )
    if "unresolved_corporate_action_mask" in template:
        batch["unresolved_corporate_action_mask"] = _pad_tensor_list(
            "unresolved_corporate_action_mask"
        )
    if "cash_dividend_yield" in template:
        batch["cash_dividend_yield"] = _pad_tensor_list("cash_dividend_yield")
        batch["cash_dividend_payment_delay_sessions"] = _pad_tensor_list(
            "cash_dividend_payment_delay_sessions"
        )
    return batch
