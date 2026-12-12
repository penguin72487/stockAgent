from __future__ import annotations

import math
import warnings
from pathlib import Path
from typing import Any, Mapping

import numpy as np
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import matplotlib.ticker as mticker
from matplotlib.patches import Patch

from stockagent.backtest.simulator import BacktestResult
from stockagent.backtest.return_metrics import (
    ZERO_NAV_LOG as _ZERO_NAV_LOG,
    clean_log_returns as _clean_log_returns,
)
from stockagent.data.walkforward import period_labels_from_contract


_PLOT_LOG_MIN = -60.0
_PLOT_LOG_MAX = 60.0
_MATPLOTLIB_TRANSFORM_DOT_WARNING = r".*invalid value encountered in dot.*"
_MATPLOTLIB_TIGHT_LAYOUT_AXES_WARNING = (
    r"This figure includes Axes that are not compatible with tight_layout.*"
)
_PLOT_ASPECT_RATIO = 17.0 / 6.0
_DEFAULT_PLOT_HEIGHT = 6.0
TRADING_SESSION_EQUITY_DISPLAY_CONTRACT = "observed_account_session_equity_v2"
TX_ONE_CONTRACT_BENCHMARK_LABEL = (
    "Benchmark (TX one-contract rolling margin account; deposits excluded)"
)
TX_CONTINUOUS_MARGIN_LABEL = "TX one contract, continuous roll, full initial margin"
# Older frozen report consumers import this name. Its value identifies the
# active report ABI, so they do not keep publishing the superseded calendar view.
CALENDAR_EQUITY_DISPLAY_CONTRACT = TRADING_SESSION_EQUITY_DISPLAY_CONTRACT


def tx_one_contract_benchmark_label(replay: Mapping[str, Any]) -> str:
    from stockagent.data.tw_futures_benchmark import TX_ONE_CONTRACT_INITIAL_MARGIN_POLICY

    if replay.get("account_policy") == TX_ONE_CONTRACT_INITIAL_MARGIN_POLICY:
        return TX_CONTINUOUS_MARGIN_LABEL
    return TX_ONE_CONTRACT_BENCHMARK_LABEL


def _periods_per_year(result: BacktestResult) -> float:
    """Resolve the calendar implied by the product's daily decision tape."""

    return 365.0 if str(result.execution_mode).strip().lower() == "crypto_perpetual" else 252.0


def _figsize_17_6(height: float = _DEFAULT_PLOT_HEIGHT) -> tuple[float, float]:
    height = max(1.0, float(height))
    return height * _PLOT_ASPECT_RATIO, height


def _pad_saved_image_to_17_6(path: Path) -> None:
    try:
        from PIL import Image

        with Image.open(path) as image:
            width, height = image.size
            if width <= 0 or height <= 0:
                return
            current = width / height
            if abs(current - _PLOT_ASPECT_RATIO) < 0.002:
                return
            if current < _PLOT_ASPECT_RATIO:
                target_width = int(round(height * _PLOT_ASPECT_RATIO))
                target_height = height
            else:
                target_width = width
                target_height = int(round(width / _PLOT_ASPECT_RATIO))
            target_width = max(width, target_width)
            target_height = max(height, target_height)
            canvas = Image.new(image.mode if image.mode in {"RGB", "RGBA"} else "RGB", (target_width, target_height), "white")
            canvas.paste(image.convert(canvas.mode), ((target_width - width) // 2, (target_height - height) // 2))
            canvas.save(path)
    except Exception:
        return


def _sanitize_matplotlib_axis_limits(fig: object) -> None:
    for ax in getattr(fig, "axes", ()):
        axis_specs = (
            ("x", ax.get_xlim, ax.set_xlim, ax.get_xscale),
            ("y", ax.get_ylim, ax.set_ylim, ax.get_yscale),
        )
        for _, getter, setter, scale_getter in axis_specs:
            try:
                lo, hi = getter()
            except Exception:
                continue
            if np.isfinite([lo, hi]).all() and lo != hi:
                continue
            default = (1e-12, 1.0) if scale_getter() == "log" else (0.0, 1.0)
            try:
                setter(*default)
            except Exception:
                pass


def _safe_tight_layout() -> None:
    fig = plt.gcf()
    _sanitize_matplotlib_axis_limits(fig)
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message=_MATPLOTLIB_TRANSFORM_DOT_WARNING,
            category=RuntimeWarning,
        )
        warnings.filterwarnings(
            "ignore",
            message=_MATPLOTLIB_TIGHT_LAYOUT_AXES_WARNING,
            category=UserWarning,
        )
        plt.tight_layout()


def _save_current_figure(output_path: str | Path, **kwargs: object) -> None:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fig = plt.gcf()
    _sanitize_matplotlib_axis_limits(fig)
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message=_MATPLOTLIB_TRANSFORM_DOT_WARNING,
            category=RuntimeWarning,
        )
        plt.savefig(path, **kwargs)
    _pad_saved_image_to_17_6(path)


def _format_risk_metrics_text(
    result: BacktestResult, *, futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> str:
    """Build a compact text block for on-chart risk metrics."""
    met = compute_metrics(result, futures_benchmark_replay=futures_benchmark_replay)
    return (
        f"CAGR: {met['cagr']:.2%}\n"
        f"Sharpe: {met['sharpe']:.3f}\n"
        f"Sortino: {met['sortino']:.3f}\n"
        f"Calmar: {met['calmar']:.3f}\n"
        f"MDD: {met['max_drawdown']:.2%}"
    )


def _add_metrics_box(ax: plt.Axes, text: str) -> None:
    """Render risk metrics box in a consistent style across plots."""
    ax.text(
        0.01,
        0.99,
        text,
        transform=ax.transAxes,
        va="top",
        ha="left",
        fontsize=10,
        bbox={"boxstyle": "round", "facecolor": "white", "alpha": 0.75, "edgecolor": "0.7"},
    )


def _build_plot_result(
    strategy_log_returns: np.ndarray,
    benchmark_log_returns: np.ndarray,
) -> BacktestResult:
    """Build a minimal BacktestResult for plotting-only metrics overlays."""
    strategy = _clean_log_returns(strategy_log_returns)
    benchmark = _clean_log_returns(benchmark_log_returns)
    rows = int(strategy.shape[0])
    return BacktestResult(
        strategy_returns=strategy,
        benchmark_returns=benchmark,
        turnovers=np.zeros(rows, dtype=np.float64),
        weights_history=np.zeros((rows, 1), dtype=np.float64),
    )


def _safe_expm1(log_sum: float) -> float:
    """expm1 that returns inf instead of raising overflow for very large log sums."""
    if log_sum >= 709.78:   # math.log(float_max) ≈ 709.78
        return math.inf
    if log_sum <= -745.13:  # underflow → -1
        return -1.0
    return math.expm1(log_sum)


def _total_log_return(log_returns: np.ndarray) -> float:
    """Return the finite cumulative log return for summary plots."""
    clean = _clean_log_returns(log_returns)
    return float(clean.sum())


def _safe_equity_for_plot(log_returns: np.ndarray) -> np.ndarray:
    """Build a plot-safe equity curve from log returns."""
    clean = _clean_log_returns(log_returns)
    cum_log = np.nan_to_num(np.cumsum(clean), nan=0.0, posinf=_PLOT_LOG_MAX, neginf=_PLOT_LOG_MIN)
    # Keep plotting range finite to avoid matplotlib overflow warnings.
    equity = np.exp(np.clip(cum_log, _PLOT_LOG_MIN, _PLOT_LOG_MAX))
    equity[np.maximum.accumulate(cum_log <= _ZERO_NAV_LOG + 1e-9)] = 0.0
    return np.nan_to_num(
        equity,
        nan=float(np.exp(_PLOT_LOG_MIN)),
        posinf=float(np.exp(_PLOT_LOG_MAX)),
        neginf=float(np.exp(_PLOT_LOG_MIN)),
    )


def _safe_log10_equity_for_plot(log_returns: np.ndarray) -> np.ndarray:
    """Build a plot-safe log10 NAV curve from log returns."""
    clean = _clean_log_returns(log_returns)
    log10_nav = np.cumsum(clean) / math.log(10.0)
    finite = log10_nav[np.isfinite(log10_nav)]
    if finite.size == 0:
        return np.zeros_like(log10_nav, dtype=np.float64)
    return np.nan_to_num(
        log10_nav,
        nan=0.0,
        posinf=float(finite.max()),
        neginf=float(finite.min()),
    )


def _finite_values(values: list[float] | np.ndarray, *, nan: float = 0.0) -> np.ndarray:
    arr = np.asarray(values, dtype=np.float64)
    return np.nan_to_num(arr, nan=nan, posinf=nan, neginf=nan)


def _finite_xy(x_values: np.ndarray, y_values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    x = np.asarray(x_values)
    y = np.asarray(y_values, dtype=np.float64)
    mask = np.isfinite(y)
    if np.issubdtype(x.dtype, np.datetime64):
        mask &= ~np.isnat(x.astype("datetime64[ns]"))
    elif np.issubdtype(x.dtype, np.number):
        mask &= np.isfinite(x.astype(np.float64))
    return x[mask], y[mask]


def _plot_finite_line(ax: plt.Axes, x_values: np.ndarray, y_values: np.ndarray, *args: object, **kwargs: object) -> None:
    x, y = _finite_xy(x_values, y_values)
    if x.size == 0 or y.size == 0:
        return
    ax.plot(x, y, *args, **kwargs)


def _trading_session_equity_display(
    dates: np.ndarray, values: np.ndarray,
) -> tuple[np.ndarray, np.ndarray] | None:
    """Return actual account marks, including account-only valuation days.

    Do not synthesize unobserved days: a gap can be a holiday or missing data,
    and neither execution nor a flat account value can be inferred from it.
    """
    dates = np.asarray(dates)
    values = np.asarray(values, dtype=np.float64)
    if (dates.ndim != 1 or values.ndim != 1 or len(dates) != len(values)
            or not len(dates) or not np.issubdtype(dates.dtype, np.datetime64)
            or np.isnat(dates).any() or not np.isfinite(values).all()):
        return None
    days = dates.astype("datetime64[D]")
    if (not np.array_equal(days.astype("datetime64[ns]"), dates.astype("datetime64[ns]"))
            or np.any(days[1:] <= days[:-1])):
        return None
    return days, values


def _plot_daily_equity_line(
    ax: plt.Axes, dates: np.ndarray, values: np.ndarray, **kwargs: object,
) -> None:
    """Draw every actual account mark, irrespective of trading activity."""
    display = _trading_session_equity_display(dates, values)
    if display is None:
        _plot_finite_line(ax, dates, values, **kwargs)
        return
    days, values = display
    marker = "o" if len(days) <= 62 else None
    ax.plot(days, values, marker=marker, markersize=3, **kwargs)
    if 1 < len(days) <= 62:
        ax.xaxis.set_major_locator(mticker.FixedLocator(mdates.date2num(days)))
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
        ax.tick_params(axis="x", labelrotation=45, labelsize=7)


def _configure_log_y_axis(ax: plt.Axes, *series: np.ndarray) -> None:
    """Configure a stable log-scale Y axis for very wide equity ranges."""
    positive = [
        np.asarray(values, dtype=np.float64)[np.asarray(values, dtype=np.float64) > 0.0]
        for values in series
    ]
    positive = [values[np.isfinite(values)] for values in positive if values.size]
    if not positive:
        return

    all_positive = np.concatenate(positive)
    y_min = max(float(all_positive.min(initial=1.0)), float(np.exp(_PLOT_LOG_MIN)))
    y_max = min(float(all_positive.max(initial=1.0)), float(np.exp(_PLOT_LOG_MAX)))
    if not np.isfinite(y_min) or not np.isfinite(y_max) or y_min <= 0.0 or y_max <= 0.0:
        return
    if y_min >= y_max:
        y_min = max(y_min / 10.0, float(np.exp(_PLOT_LOG_MIN)))
        y_max = min(y_max * 10.0, float(np.exp(_PLOT_LOG_MAX)))
        if y_min >= y_max:
            return

    ax.set_yscale("log")
    ax.set_ylim(y_min, y_max)

    min_exp = int(np.floor(np.log10(y_min)))
    max_exp = int(np.ceil(np.log10(y_max)))
    span = max_exp - min_exp
    step = max(1, int(np.ceil(span / 12)))
    exponents = np.arange(min_exp, max_exp + 1, step, dtype=np.int32)
    ticks = np.power(10.0, exponents.astype(np.float64))

    ax.yaxis.set_major_locator(mticker.FixedLocator(ticks))
    ax.yaxis.set_major_formatter(mticker.LogFormatterSciNotation(base=10.0))
    ax.yaxis.set_minor_locator(mticker.NullLocator())


def _max_drawdown_from_log_returns(log_returns: np.ndarray) -> float:
    """Compute max drawdown in log-space without unstable exp/divide operations."""
    clean = _clean_log_returns(log_returns)
    if clean.size == 0:
        return 0.0
    cum_log = np.cumsum(clean)
    # NAV starts at 1.0 (log NAV 0.0), so a loss on the first observed day is
    # already a drawdown.  Without the initial zero peak, a series that starts
    # negative and never recovers incorrectly reports no drawdown.
    cumulative_with_initial = np.concatenate((np.zeros(1, dtype=np.float64), cum_log))
    running_max_log = np.maximum.accumulate(cumulative_with_initial)[1:]
    dd = np.expm1(np.clip(cum_log - running_max_log, _PLOT_LOG_MIN, 0.0))
    return float(dd.min(initial=0.0))


def _annotate_max_drawdown_segment(
    ax: plt.Axes,
    dates: np.ndarray,
    equity_curve: np.ndarray,
    color: str = "tab:red",
) -> None:
    """Connect MDD peak-to-trough with a dashed line and label the drawdown percent."""
    x_values, equity = _finite_xy(np.asarray(dates), np.asarray(equity_curve, dtype=np.float64))
    equity = np.maximum(equity, float(np.exp(_PLOT_LOG_MIN)))
    if equity.size < 2 or x_values.size != equity.size:
        return

    running_max = np.maximum.accumulate(equity)
    safe_running_max = np.maximum(running_max, 1e-12)
    drawdowns = equity / safe_running_max - 1.0
    trough_idx = int(np.argmin(drawdowns))
    mdd = float(drawdowns[trough_idx])
    if mdd >= 0.0:
        return

    peak_idx = int(np.argmax(equity[: trough_idx + 1]))
    x_peak = x_values[peak_idx]
    x_trough = x_values[trough_idx]
    y_peak = float(equity[peak_idx])
    y_trough = float(equity[trough_idx])

    ax.plot(
        [x_peak, x_trough],
        [y_peak, y_trough],
        linestyle="--",
        color=color,
        linewidth=1.8,
        alpha=0.9,
        label="_nolegend_",
        zorder=5,
    )
    ax.scatter([x_peak, x_trough], [y_peak, y_trough], color=color, s=22, zorder=6, label="_nolegend_")
    ax.annotate(
        f"{mdd:.2%}",
        xy=(x_trough, y_trough),
        xytext=(8, -10),
        textcoords="offset points",
        color=color,
        fontsize=9,
        fontweight="bold",
        bbox={"boxstyle": "round,pad=0.2", "facecolor": "white", "alpha": 0.7, "edgecolor": "none"},
    )


def _strategy_account_path(
    result: BacktestResult, dates: np.ndarray | None = None,
) -> tuple[np.ndarray | None, np.ndarray]:
    """Use actual account dates when futures settle without a stock decision."""
    ledger = result.futures_account_ledger
    if ledger is None:
        return dates, _clean_log_returns(result.strategy_returns)
    from stockagent.training.futures_account_artifact import validate_dated_futures_backtest
    decision_dates = ledger.decision_dates if dates is None else dates
    validate_dated_futures_backtest(result, decision_dates, ledger)
    return ledger.dates, _clean_log_returns(ledger.strategy_returns)


def _account_metric_rows(
    result: BacktestResult, dates: np.ndarray | None = None,
    *, futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray] | None:
    """Align risk metrics to actual account days without inventing TX trades.

    The legacy decision-only benchmark carries its value across account-only
    nodes. An explicit TX replay instead supplies its own dated marks and can
    have a nonzero return on such a node. This optional in-memory report input
    does not establish source admission or change the persisted artifact ABI.
    """
    ledger = result.futures_account_ledger
    if ledger is None:
        if futures_benchmark_replay is not None:
            raise ValueError("a dated futures benchmark requires a dated strategy account ledger")
        return None
    account_dates, returns = _strategy_account_path(result, dates)
    if futures_benchmark_replay is not None:
        replay = futures_benchmark_replay
        if (not isinstance(replay, Mapping)
                or replay.get("account_replay_contract") != "tx_one_contract_account_calendar_replay_v1"
                or replay.get("account_scope") not in {
                    "continuous_from_first_supplied_event", "independent_window_reset"}
                or replay.get("account_calendar_fingerprint") != ledger.calendar_fingerprint
                or not np.array_equal(replay.get("dates"), account_dates)
                or not np.array_equal(replay.get("decision_dates"), ledger.decision_dates)):
            raise ValueError("dated TX benchmark replay and strategy calendar differ")
        market = np.asarray(replay.get("market_session_mask"))
        account_benchmark = np.asarray(replay.get("benchmark_log_returns"))
        decisions = np.asarray(replay.get("decision_log_returns"))
        if (market.dtype != np.bool_ or not np.array_equal(market, ~ledger.account_only_mask)
                or account_benchmark.shape != account_dates.shape
                or decisions.shape != ledger.decision_dates.shape
                or not np.issubdtype(account_benchmark.dtype, np.floating)
                or not np.issubdtype(decisions.dtype, np.floating)
                or not np.isfinite(account_benchmark).all() or not np.isfinite(decisions).all()):
            raise ValueError("dated TX benchmark replay has invalid account returns or sessions")
        aggregated = np.zeros(len(ledger.decision_dates), dtype=np.float64)
        owners = np.searchsorted(ledger.decision_dates, account_dates, side="left")
        if np.any(owners >= len(aggregated)):
            raise ValueError("dated TX benchmark replay has an unowned account event")
        np.add.at(aggregated, owners, account_benchmark)
        if not np.allclose(aggregated, decisions, rtol=1e-12, atol=1e-12):
            raise ValueError("dated TX benchmark replay decision returns disagree with account events")
        return account_dates, returns, account_benchmark.astype(np.float64, copy=False), _finite_values(ledger.turnovers)
    benchmark = _clean_log_returns(result.benchmark_returns).reshape(-1)
    if benchmark.shape != ledger.decision_dates.shape:
        raise ValueError("dated futures benchmark differs from its decision calendar")
    aligned_benchmark = np.zeros(len(account_dates), dtype=np.float64)
    aligned_benchmark[~ledger.account_only_mask] = benchmark
    return account_dates, returns, aligned_benchmark, _finite_values(ledger.turnovers)


def compute_metrics(
    result: BacktestResult, *, futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> dict[str, float]:
    """Compute portfolio performance metrics from a BacktestResult.

    Returns a dict with:
        cumulative_return, annualized_return, cagr, sharpe, benchmark_sharpe, sortino, benchmark_sortino,
        max_drawdown, calmar, turnover, daily_hit_rate, excess_return_vs_benchmark,
        cumulative_benchmark
    """
    from stockagent.backtest.futures_data_validity import reject_invalid_carry_artifact
    reject_invalid_carry_artifact(result)
    account = _account_metric_rows(result, futures_benchmark_replay=futures_benchmark_replay)
    if account is None:
        r = _clean_log_returns(result.strategy_returns)
        b = _clean_log_returns(result.benchmark_returns)
        turnovers = _finite_values(result.turnovers)
    else:
        _, r, b, turnovers = account

    # r and b are log returns; cumulative = exp(sum) - 1
    cum_r = _safe_expm1(float(r.sum()))
    cum_b = _safe_expm1(float(b.sum()))

    avg = float(r.mean())
    std = float(r.std(ddof=0))
    avg_b = float(b.mean())
    std_b = float(b.std(ddof=0))
    periods = _periods_per_year(result)
    annualizer = math.sqrt(periods)
    ann_r = _safe_expm1(float(avg * periods))
    sharpe = float(avg / std * annualizer) if std > 0 else 0.0
    benchmark_sharpe = float(avg_b / std_b * annualizer) if std_b > 0 else 0.0
    downside = np.minimum(r, 0.0)
    downside_b = np.minimum(b, 0.0)
    downside_dev = float(np.sqrt(np.mean(np.square(downside))))
    downside_dev_b = float(np.sqrt(np.mean(np.square(downside_b))))
    sortino = float(avg / downside_dev * annualizer) if downside_dev > 0 else 0.0
    benchmark_sortino = float(avg_b / downside_dev_b * annualizer) if downside_dev_b > 0 else 0.0

    max_dd = _max_drawdown_from_log_returns(r)
    calmar = ann_r / abs(max_dd) if max_dd < 0.0 else 0.0

    return {
        "cumulative_return": cum_r,
        "annualized_return": ann_r,
        "cagr": ann_r,
        "sharpe": sharpe,
        "benchmark_sharpe": benchmark_sharpe,
        "sortino": sortino,
        "benchmark_sortino": benchmark_sortino,
        "max_drawdown": max_dd,
        "calmar": calmar,
        "turnover": float(turnovers.mean()) if turnovers.size else 0.0,
        "daily_hit_rate": float((r > 0).mean()) if r.size else 0.0,
        "excess_return_vs_benchmark": cum_r - cum_b,
        "cumulative_benchmark": cum_b,
    }


def reporting_weight_history(result: BacktestResult) -> tuple[np.ndarray, str]:
    """Return an explicitly labelled allocation surface, never contracts as weights.

    Exact futures retain signed whole contracts in ``weights_history`` for
    recurrent-account replay.  Their saved requests can explain the policy's
    allocation, but cannot establish realised notional exposure without prices,
    multipliers and the opening account equity.
    """
    mode = str(result.execution_mode).strip().lower()
    unit = str(result.settlement_ledger_unit).strip().lower()
    use_requests = unit == "contract_quantity" or mode in {
        "tw_index_futures_day", "tw_index_derivatives_day",
    }
    if not use_requests:
        return np.asarray(result.weights_history), "Weight"
    if result.requested_weights_history is None:
        raise ValueError(
            f"{mode} {unit} allocation reporting requires requested weight history; "
            "contract quantities cannot be reported as exposure weights"
        )
    requested = np.asarray(result.requested_weights_history)
    if requested.ndim != 2 or requested.shape[0] != len(result.strategy_returns):
        raise ValueError("requested allocation history must be row-aligned [T,S]")
    label = (
        "Requested Initial Margin Budget"
        if result.futures_margin_audit is not None
        else "Requested Notional Exposure"
    )
    return requested, label


def _aligned_dated_backtest_rows(
    result: BacktestResult,
    dates: np.ndarray,
    *, futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Return the common valid dated rows used by annual and total metrics."""
    date_values = np.asarray(dates, dtype="datetime64[D]").reshape(-1)
    account = _account_metric_rows(result, date_values, futures_benchmark_replay=futures_benchmark_replay)
    if account is not None:
        return account
    strategy_returns = _clean_log_returns(result.strategy_returns).reshape(-1)
    benchmark_returns = _clean_log_returns(result.benchmark_returns).reshape(-1)
    turnovers = _finite_values(result.turnovers).reshape(-1)

    row_count = min(
        int(date_values.size),
        int(strategy_returns.size),
        int(benchmark_returns.size),
        int(turnovers.size),
    )
    if row_count <= 0:
        return (
            date_values[:0],
            strategy_returns[:0],
            benchmark_returns[:0],
            turnovers[:0],
        )

    date_values = date_values[:row_count]
    valid_dates = ~np.isnat(date_values)
    return (
        date_values[valid_dates],
        strategy_returns[:row_count][valid_dates],
        benchmark_returns[:row_count][valid_dates],
        turnovers[:row_count][valid_dates],
    )


def compute_metrics_by_year(
    result: BacktestResult,
    dates: np.ndarray,
    *,
    period_contract: Mapping[str, Any] | None = None,
    futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> dict[int, dict[str, float]]:
    """Compute annual performance metrics.

    Args:
        result: BacktestResult containing daily returns
        dates: numpy array of datetime64 (shape [T])
    Returns:
        dict mapping year -> annual metrics
    """
    date_values, r, b, turnover = _aligned_dated_backtest_rows(
        result, dates, futures_benchmark_replay=futures_benchmark_replay,
    )
    if date_values.size == 0:
        return {}
    years = (
        period_labels_from_contract(date_values, period_contract)
        if period_contract is not None
        else date_values.astype("datetime64[Y]").astype(np.int64) + 1970
    )
    annual_metrics = {}
    periods = _periods_per_year(result)
    annualizer = math.sqrt(periods)
    for year in np.unique(years):
        mask = years == year
        r_year = r[mask]
        b_year = b[mask]
        turnover_year = turnover[mask]

        cum_r = _safe_expm1(float(r_year.sum()))
        cum_b = _safe_expm1(float(b_year.sum()))
        avg = float(r_year.mean())
        std = float(r_year.std(ddof=0)) + 1e-8
        avg_b = float(b_year.mean())
        std_b = float(b_year.std(ddof=0)) + 1e-8
        ann_r = _safe_expm1(float(avg * periods))
        sharpe = float(avg / std * annualizer)
        benchmark_sharpe = float(avg_b / std_b * annualizer)
        downside = np.minimum(r_year, 0.0)
        downside_b = np.minimum(b_year, 0.0)
        downside_dev = float(np.sqrt(np.mean(np.square(downside))))
        downside_dev_b = float(np.sqrt(np.mean(np.square(downside_b))))
        sortino = float(avg / downside_dev * annualizer) if downside_dev > 0 else 0.0
        benchmark_sortino = float(avg_b / downside_dev_b * annualizer) if downside_dev_b > 0 else 0.0

        max_dd = _max_drawdown_from_log_returns(r_year)
        calmar = ann_r / abs(max_dd) if max_dd < 0.0 else 0.0

        entry: dict[str, float] = {
            "cumulative_return": cum_r,
            "annualized_return": ann_r,
            "cagr": ann_r,
            "sharpe": sharpe,
            "benchmark_sharpe": benchmark_sharpe,
            "sortino": sortino,
            "benchmark_sortino": benchmark_sortino,
            "max_drawdown": max_dd,
            "calmar": calmar,
            "turnover": float(turnover_year.mean()),
            "daily_hit_rate": float((r_year > 0).mean()),
            "excess_return_vs_benchmark": cum_r - cum_b,
            "cumulative_benchmark": cum_b,
        }
        annual_metrics[int(year)] = entry

    return annual_metrics


def generate_annual_report(
    result: BacktestResult,
    dates: np.ndarray,
    output_path: str | None = None,
    *,
    period_contract: Mapping[str, Any] | None = None,
    futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> str:
    """Generate a text report of annual performance.

    Args:
        result: BacktestResult
        dates: datetime64 array [T]
        output_path: optional file path to save report
    Returns:
        formatted report string
    """
    annual_metrics = compute_metrics_by_year(
        result, dates, period_contract=period_contract, futures_benchmark_replay=futures_benchmark_replay,
    )
    _, r_all, b_all, turnover_all = _aligned_dated_backtest_rows(
        result, dates, futures_benchmark_replay=futures_benchmark_replay,
    )

    # Column widths: Year(8) Strategy(12) Benchmark(12) Excess(12) Sharpe(10) BenchSharpe(11) MaxDD(10) Turnover(10)
    width = 109
    lines = ["Annual Performance Report", "=" * width]
    if futures_benchmark_replay is not None:
        lines.append(tx_one_contract_benchmark_label(futures_benchmark_replay))
    if period_contract is not None and period_contract.get("mode") == "lookback_shifted":
        lines.append(
            f"Annual period: first trading session + {period_contract['offset_sessions']} sessions "
            "through the next annual boundary (exclusive)."
        )
    header = (
        f"{'Year':<8} {'Strategy':>12} {'Benchmark':>12} {'Excess':>12} "
        f"{'Sharpe':>10} {'BenchShrp':>11} {'Max DD':>10} {'Turnover':>10}"
    )
    lines.append(header)
    lines.append("-" * width)

    for year in sorted(annual_metrics.keys()):
        m = annual_metrics[year]
        row = (
            f"{year:<8} {m['cumulative_return']:>11.2%} {m['cumulative_benchmark']:>12.2%} "
            f"{m['excess_return_vs_benchmark']:>12.2%} "
            f"{m['sharpe']:>10.3f} {m['benchmark_sharpe']:>11.3f} {m['max_drawdown']:>10.2%} {m['turnover']:>10.4f}"
        )
        lines.append(row)

    # --- Summary row (full-period) ---
    lines.append("=" * width)
    cum_r_total = _safe_expm1(float(r_all.sum()))
    cum_b_total = _safe_expm1(float(b_all.sum()))
    avg = float(r_all.mean())
    std = float(r_all.std(ddof=0)) + 1e-8
    avg_b = float(b_all.mean())
    std_b = float(b_all.std(ddof=0)) + 1e-8
    annualizer = math.sqrt(_periods_per_year(result))
    sharpe_total = float(avg / std * annualizer)
    benchmark_sharpe_total = float(avg_b / std_b * annualizer)
    downside_total = np.minimum(r_all, 0.0)
    downside_total_b = np.minimum(b_all, 0.0)
    downside_total_dev = float(np.sqrt(np.mean(np.square(downside_total))))
    downside_total_dev_b = float(np.sqrt(np.mean(np.square(downside_total_b))))
    sortino_total = float(avg / downside_total_dev * annualizer) if downside_total_dev > 0 else 0.0
    benchmark_sortino_total = float(avg_b / downside_total_dev_b * annualizer) if downside_total_dev_b > 0 else 0.0
    max_dd_total = _max_drawdown_from_log_returns(r_all)
    turnover_total = float(turnover_all.mean()) if turnover_all.size else 0.0

    summary_row = (
        f"{'TOTAL':<8} {cum_r_total:>11.2%} {cum_b_total:>12.2%} "
        f"{cum_r_total - cum_b_total:>12.2%} "
        f"{sharpe_total:>10.3f} {benchmark_sharpe_total:>11.3f} {max_dd_total:>10.2%} {turnover_total:>10.4f}"
    )
    lines.append(summary_row)
    lines.append(
        f"{'':<8} {'':>12} {'':>12} {'':>12} "
        f"{'Sortino':>10} {'BenchSrt':>11} {'':>10} {'':>10}"
    )
    lines.append(
        f"{'':<8} {'':>12} {'':>12} {'':>12} "
        f"{sortino_total:>10.3f} {benchmark_sortino_total:>11.3f} {'':>10} {'':>10}"
    )

    report = "\n".join(lines)

    if output_path:
        with open(output_path, "w") as f:
            f.write(report)

    return report


def plot_annual_performance(
    result: BacktestResult,
    dates: np.ndarray,
    output_path: str | Path | None = None,
    *,
    scope_label: str = "",
    benchmark_label: str = "Benchmark",
    period_contract: Mapping[str, Any] | None = None,
    futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> None:
    """Plot annual performance comparison: strategy vs benchmark.
    
    Args:
        result: BacktestResult
        dates: datetime64 array [T]
        output_path: optional file path to save figure
    """
    annual_metrics = compute_metrics_by_year(
        result, dates, period_contract=period_contract, futures_benchmark_replay=futures_benchmark_replay,
    )
    if futures_benchmark_replay is not None:
        benchmark_label = tx_one_contract_benchmark_label(futures_benchmark_replay)
    risk_text = _format_risk_metrics_text(result, futures_benchmark_replay=futures_benchmark_replay)
    years = sorted(annual_metrics.keys())
    
    strategy_returns = _finite_values([annual_metrics[y]["cumulative_return"] for y in years])
    benchmark_returns = _finite_values([annual_metrics[y]["cumulative_benchmark"] for y in years])
    sharpe_ratios = _finite_values([annual_metrics[y]["sharpe"] for y in years])
    benchmark_sharpes = _finite_values([annual_metrics[y]["benchmark_sharpe"] for y in years])
    
    fig, axes = plt.subplots(2, 1, figsize=_figsize_17_6(8.0))
    
    # Panel 1: Annual returns
    ax = axes[0]
    x = np.arange(len(years))
    width = 0.35
    ax.bar(x - width/2, strategy_returns, width, label="Strategy", alpha=0.8)
    ax.bar(x + width/2, benchmark_returns, width, label=benchmark_label, alpha=0.8)
    ax.set_xlabel("Year")
    ax.set_ylabel("Annual Return")
    ax.set_title(
        f"{scope_label}: Annual Returns: Strategy vs {benchmark_label}"
        if scope_label
        else "Annual Returns: Strategy vs Benchmark"
    )
    ax.set_xticks(x)
    ax.set_xticklabels(years)
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    ax.axhline(y=0, color="black", linestyle="-", linewidth=0.5)
    _add_metrics_box(ax, risk_text)
    
    # Panel 2: Sharpe ratio by year
    ax = axes[1]
    _plot_finite_line(ax, np.asarray(years), sharpe_ratios, marker="o", linewidth=2, markersize=8, label="Strategy Sharpe")
    _plot_finite_line(ax, np.asarray(years), benchmark_sharpes, marker="s", linewidth=2, markersize=6, label=f"{benchmark_label} Sharpe")
    ax.set_xlabel("Year")
    ax.set_ylabel("Sharpe Ratio")
    ax.set_title(
        f"{scope_label}: Annual Sharpe Ratio"
        if scope_label
        else "Annual Sharpe Ratio"
    )
    ax.grid(True, alpha=0.3)
    ax.axhline(y=0, color="red", linestyle="--", linewidth=1)
    ax.legend()
    
    _safe_tight_layout()
    
    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_equity_curve(
    result: BacktestResult,
    dates: np.ndarray,
    output_path: str | Path | None = None,
    *,
    scope_label: str = "",
    benchmark_label: str = "Benchmark",
    futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> None:
    """Plot cumulative equity curve for strategy and benchmark.

    Args:
        result: BacktestResult
        dates: datetime64 array [T]
        output_path: optional file path to save figure
    """
    strategy_dates, r = _strategy_account_path(result, np.asarray(dates))
    account = _account_metric_rows(
        result, np.asarray(dates), futures_benchmark_replay=futures_benchmark_replay,
    )
    if futures_benchmark_replay is not None:
        benchmark_label = tx_one_contract_benchmark_label(futures_benchmark_replay)
    benchmark_dates = np.asarray(dates) if account is None else account[0]
    b = _clean_log_returns(result.benchmark_returns) if account is None else account[2]

    strategy_equity = _safe_equity_for_plot(r)
    benchmark_equity = _safe_equity_for_plot(b)

    fig, ax = plt.subplots(figsize=_figsize_17_6())
    _plot_daily_equity_line(ax, np.asarray(strategy_dates), strategy_equity, label="Strategy", linewidth=2, alpha=0.8)
    _plot_daily_equity_line(ax, benchmark_dates, benchmark_equity, label=benchmark_label, linewidth=2, alpha=0.8)
    _annotate_max_drawdown_segment(ax, strategy_dates, strategy_equity)
    ax.set_xlabel("Date")
    ax.set_ylabel("Cumulative Value (starting at 1.0)")
    ax.set_title(
        f"{scope_label}: Strategy vs {benchmark_label} Equity Curve"
        if scope_label
        else "Strategy vs Benchmark Equity Curve"
    )
    ax.legend()
    ax.grid(True, alpha=0.3)
    _add_metrics_box(ax, _format_risk_metrics_text(result, futures_benchmark_replay=futures_benchmark_replay))

    _safe_tight_layout()

    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_equity_curve_log(
    result: BacktestResult,
    dates: np.ndarray,
    output_path: str | Path | None = None,
    *,
    scope_label: str = "",
    benchmark_label: str = "Benchmark",
    futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> None:
    """Plot cumulative equity curve for strategy and benchmark (log scale Y-axis).

    Args:
        result: BacktestResult
        dates: datetime64 array [T]
        output_path: optional file path to save figure
    """
    strategy_dates, r = _strategy_account_path(result, np.asarray(dates))
    account = _account_metric_rows(
        result, np.asarray(dates), futures_benchmark_replay=futures_benchmark_replay,
    )
    if futures_benchmark_replay is not None:
        benchmark_label = tx_one_contract_benchmark_label(futures_benchmark_replay)
    benchmark_dates = np.asarray(dates) if account is None else account[0]
    b = _clean_log_returns(result.benchmark_returns) if account is None else account[2]

    strategy_equity = _safe_equity_for_plot(r)
    benchmark_equity = _safe_equity_for_plot(b)

    fig, ax = plt.subplots(figsize=_figsize_17_6())
    _plot_daily_equity_line(ax, np.asarray(strategy_dates), strategy_equity, label="Strategy", linewidth=2, alpha=0.8)
    _plot_daily_equity_line(ax, benchmark_dates, benchmark_equity, label=benchmark_label, linewidth=2, alpha=0.8)
    _annotate_max_drawdown_segment(ax, strategy_dates, strategy_equity)
    ax.set_xlabel("Date")
    ax.set_ylabel("Cumulative Value (log scale, starting at 1.0)")
    _configure_log_y_axis(ax, strategy_equity, benchmark_equity)
    ax.set_title(
        f"{scope_label}: Strategy vs {benchmark_label} Equity Curve (Log Scale)"
        if scope_label
        else "Strategy vs Benchmark Equity Curve (Log Scale)"
    )
    ax.legend()
    ax.grid(True, alpha=0.3, which="both")
    _add_metrics_box(ax, _format_risk_metrics_text(result, futures_benchmark_replay=futures_benchmark_replay))
    
    _safe_tight_layout()
    
    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_leverage_curve(
    result: BacktestResult,
    dates: np.ndarray,
    output_path: str | Path | None = None,
    target_leverage: float = 1.0,
) -> None:
    """Plot realised daily gross leverage from weights history.

    Gross leverage is defined as sum(abs(weights)) each day.
    """
    if str(result.settlement_ledger_unit).strip().lower() == "contract_quantity":
        raise ValueError(
            "realised futures leverage requires marked contract notionals and "
            "opening equity; signed contract counts are not leverage"
        )
    weights = np.asarray(result.weights_history, dtype=np.float64)
    if weights.ndim != 2 or weights.size == 0:
        return

    leverage_series = np.sum(np.abs(np.nan_to_num(weights, nan=0.0, posinf=0.0, neginf=0.0)), axis=1)
    if leverage_series.size == 0:
        return

    fig, ax = plt.subplots(figsize=_figsize_17_6())
    _plot_finite_line(ax, np.asarray(dates), leverage_series, label="Realized Gross Leverage", linewidth=1.8, alpha=0.9)
    ax.axhline(
        y=float(target_leverage),
        color="tab:red",
        linestyle="--",
        linewidth=1.2,
        label=f"Target {float(target_leverage):.2f}x",
    )
    ax.set_xlabel("Date")
    ax.set_ylabel("Gross Leverage")
    ax.set_title("Daily Gross Leverage")
    ax.grid(True, alpha=0.3)
    ax.legend()
    _add_metrics_box(ax, _format_risk_metrics_text(result))

    _safe_tight_layout()

    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_configured_leverage_equity_curve(
    result: BacktestResult,
    dates: np.ndarray,
    output_path: str | Path | None = None,
    leverage: float = 1.0,
    *,
    scope_label: str = "",
    benchmark_label: str = "Benchmark",
    futures_benchmark_replay: Mapping[str, Any] | None = None,
) -> None:
    """Plot equity curve from strategy returns generated by the reporting leverage multiplier."""
    strategy_dates, r = _strategy_account_path(result, np.asarray(dates))
    account = _account_metric_rows(
        result, np.asarray(dates), futures_benchmark_replay=futures_benchmark_replay,
    )
    if futures_benchmark_replay is not None:
        benchmark_label = tx_one_contract_benchmark_label(futures_benchmark_replay)
    benchmark_dates = np.asarray(dates) if account is None else account[0]
    b = _clean_log_returns(result.benchmark_returns) if account is None else account[2]

    strategy_equity = _safe_equity_for_plot(r)
    benchmark_equity = _safe_equity_for_plot(b)

    fig, ax = plt.subplots(figsize=_figsize_17_6())
    _plot_daily_equity_line(
        ax,
        np.asarray(strategy_dates),
        strategy_equity,
        label=f"Strategy (leverage={float(leverage):.2f}x)",
        linewidth=2.2,
        alpha=0.9,
    )
    _plot_daily_equity_line(ax, benchmark_dates, benchmark_equity, label=benchmark_label, linewidth=1.8, alpha=0.8)
    _annotate_max_drawdown_segment(ax, strategy_dates, strategy_equity)
    ax.set_xlabel("Date")
    ax.set_ylabel("Cumulative Value (starting at 1.0)")
    ax.set_title(
        f"{scope_label}: Equity Curve (Configured Leverage Run)"
        if scope_label
        else "Equity Curve (Configured Leverage Run)"
    )
    ax.legend()
    ax.grid(True, alpha=0.3)

    # These are the realised risk metrics from the configured-leverage run.
    risk_text = _format_risk_metrics_text(result, futures_benchmark_replay=futures_benchmark_replay)
    info_text = f"{risk_text}\nLeverage: {float(leverage):.2f}x"
    _add_metrics_box(ax, info_text)

    _safe_tight_layout()

    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_fold_first_year_returns(
    all_first_year_dates: list[np.ndarray],
    all_first_year_strategy_log: list[np.ndarray],
    all_first_year_baseline_log: list[np.ndarray],
    output_path: str | Path | None = None,
    *,
    scope_label: str = "Walkforward First-Test-Year",
    benchmark_label: str = "Benchmark",
) -> None:
    """Plot all folds' first test-year daily cumulative NAV as a single line per strategy/baseline, X axis is date, Y axis is log scale."""
    if not all_first_year_dates:
        return

    # Concatenate all folds' first-year daily returns and dates
    all_dates = np.concatenate(all_first_year_dates)
    all_strategy = np.concatenate(all_first_year_strategy_log)
    all_baseline = np.concatenate(all_first_year_baseline_log)

    # Sort by date
    order = np.argsort(all_dates, kind="stable")
    dates_sorted = all_dates[order]
    strat_sorted = all_strategy[order]
    base_sorted = all_baseline[order]
    unique_date = np.concatenate(
        (np.asarray([True]), dates_sorted[1:] != dates_sorted[:-1])
    )
    dates_sorted = dates_sorted[unique_date]
    strat_sorted = strat_sorted[unique_date]
    base_sorted = base_sorted[unique_date]

    # Compute cumulative NAV
    strat_nav = _safe_equity_for_plot(strat_sorted)
    base_nav = _safe_equity_for_plot(base_sorted)

    date_values = np.asarray(dates_sorted, dtype="datetime64[ns]")

    fig, ax = plt.subplots(figsize=_figsize_17_6())
    _plot_daily_equity_line(ax, date_values, strat_nav, label="Strategy", linewidth=2.2)
    _plot_daily_equity_line(ax, date_values, base_nav, label=benchmark_label, linewidth=2.2)
    _annotate_max_drawdown_segment(ax, date_values, strat_nav)
    ax.set_xlabel("Date")
    ax.set_ylabel("Cumulative NAV (log scale, start=1)")
    ax.set_title(f"{scope_label} Daily Cumulative NAV (All Folds)")
    _configure_log_y_axis(ax, strat_nav, base_nav)
    ax.axhline(y=1.0, color="black", linewidth=0.8)
    ax.grid(True, alpha=0.3, which="both")
    ax.legend()
    combined_result = _build_plot_result(strat_sorted, base_sorted)
    _add_metrics_box(ax, _format_risk_metrics_text(combined_result))

    fig.autofmt_xdate()
    _safe_tight_layout()
    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_fold_first_year_returns_log10(
    all_first_year_dates: list[np.ndarray],
    all_first_year_strategy_log: list[np.ndarray],
    all_first_year_baseline_log: list[np.ndarray],
    output_path: str | Path | None = None,
    *,
    scope_label: str = "Walkforward First-Test-Year",
    benchmark_label: str = "Benchmark",
    show_all_folds: bool = True,
) -> None:
    """Plot all folds' first test-year daily cumulative log10 NAV."""
    if not all_first_year_dates:
        return

    all_dates = np.concatenate(all_first_year_dates)
    all_strategy = np.concatenate(all_first_year_strategy_log)
    all_baseline = np.concatenate(all_first_year_baseline_log)

    order = np.argsort(all_dates, kind="stable")
    dates_sorted = all_dates[order]
    strat_sorted = all_strategy[order]
    base_sorted = all_baseline[order]
    unique_date = np.concatenate(
        (np.asarray([True]), dates_sorted[1:] != dates_sorted[:-1])
    )
    dates_sorted = dates_sorted[unique_date]
    strat_sorted = strat_sorted[unique_date]
    base_sorted = base_sorted[unique_date]

    strat_log10_nav = _safe_log10_equity_for_plot(strat_sorted)
    base_log10_nav = _safe_log10_equity_for_plot(base_sorted)
    date_values = np.asarray(dates_sorted, dtype="datetime64[ns]")

    fig, ax = plt.subplots(figsize=_figsize_17_6())
    _plot_daily_equity_line(ax, date_values, strat_log10_nav, label="Strategy", linewidth=2.2)
    _plot_daily_equity_line(ax, date_values, base_log10_nav, label=benchmark_label, linewidth=2.2)
    ax.set_xlabel("Date")
    ax.set_ylabel("log10(Cumulative NAV), start=0")
    fold_suffix = " (All Folds)" if show_all_folds else ""
    ax.set_title(f"{scope_label} Daily log10 Cumulative NAV{fold_suffix}")
    ax.axhline(y=0.0, color="black", linewidth=0.8)
    ax.grid(True, alpha=0.3)
    ax.legend()
    combined_result = _build_plot_result(strat_sorted, base_sorted)
    _add_metrics_box(ax, _format_risk_metrics_text(combined_result))

    fig.autofmt_xdate()
    _safe_tight_layout()
    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_first_year_fold_metric_bars(
    fold_ids: list[int],
    all_first_year_strategy_log: list[np.ndarray],
    all_first_year_baseline_log: list[np.ndarray],
    output_path: str | Path | None = None,
    *,
    scope_label: str = "First Test Year",
    benchmark_label: str = "Benchmark",
    experimental_fold_ids: set[int] | None = None,
) -> None:
    """Plot per-fold first-test-year log-return/risk metrics."""
    if not fold_ids:
        return

    experimental = {int(value) for value in experimental_fold_ids or set()}
    labels = [
        f"F{int(fold_id):02d}{'*' if int(fold_id) in experimental else ''}"
        for fold_id in fold_ids
    ]
    rows: list[dict[str, float]] = []
    for strategy, baseline in zip(all_first_year_strategy_log, all_first_year_baseline_log, strict=False):
        strategy_log_return = _total_log_return(strategy)
        baseline_log_return = _total_log_return(baseline)
        result = _build_plot_result(strategy, baseline)
        metrics = compute_metrics(result)
        rows.append(
            {
                "strategy_return": strategy_log_return,
                "baseline_return": baseline_log_return,
                "excess_return": strategy_log_return - baseline_log_return,
                "strategy_sharpe": float(metrics["sharpe"]),
                "benchmark_sharpe": float(metrics["benchmark_sharpe"]),
                "strategy_sortino": float(metrics["sortino"]),
                "benchmark_sortino": float(metrics["benchmark_sortino"]),
                "strategy_max_drawdown": float(metrics["max_drawdown"]),
                "benchmark_max_drawdown": float(
                    _max_drawdown_from_log_returns(baseline)
                ),
            }
        )
    if not rows:
        return

    x = np.arange(len(rows), dtype=np.float64)
    width = 0.36
    fig, axes = plt.subplots(2, 2, figsize=_figsize_17_6(9.0))

    strategy_return = _finite_values([row["strategy_return"] for row in rows])
    baseline_return = _finite_values([row["baseline_return"] for row in rows])
    excess_return = _finite_values([row["excess_return"] for row in rows])
    strategy_sharpe = _finite_values(
        [row["strategy_sharpe"] for row in rows]
    )
    benchmark_sharpe = _finite_values(
        [row["benchmark_sharpe"] for row in rows]
    )
    strategy_sortino = _finite_values(
        [row["strategy_sortino"] for row in rows]
    )
    benchmark_sortino = _finite_values(
        [row["benchmark_sortino"] for row in rows]
    )
    strategy_max_drawdown = _finite_values(
        [row["strategy_max_drawdown"] for row in rows]
    )
    benchmark_max_drawdown = _finite_values(
        [row["benchmark_max_drawdown"] for row in rows]
    )

    # Preserve the report's historical Matplotlib blue/orange identity.  Extra
    # series use lighter tones from the same family rather than new hues.
    strategy_blue = "#1F77B4"
    strategy_light_blue = "#6BAED6"
    benchmark_orange = "#FF7F0E"
    benchmark_light_orange = "#FFBB78"

    ax = axes[0, 0]
    ax.bar(
        x - width / 2,
        strategy_return,
        width,
        color=strategy_blue,
        label="Strategy",
    )
    ax.bar(
        x + width / 2,
        baseline_return,
        width,
        color=benchmark_orange,
        label=benchmark_label,
    )
    ax.axhline(0.0, color="black", linewidth=0.8)
    ax.set_title(f"{scope_label} Cumulative Log Return")
    ax.set_ylabel("Log return")
    ax.legend()

    ax = axes[0, 1]
    ax.bar(
        x,
        excess_return,
        color=np.where(
            excess_return >= 0.0,
            strategy_blue,
            benchmark_orange,
        ),
    )
    ax.axhline(0.0, color="black", linewidth=0.8)
    ax.set_title(f"{scope_label} Excess Log Return")
    ax.set_ylabel(f"Strategy - {benchmark_label}")

    ax = axes[1, 0]
    _plot_finite_line(
        ax,
        x,
        strategy_sharpe,
        marker="o",
        color=strategy_blue,
        linestyle="-",
        label="Strategy Sharpe",
    )
    _plot_finite_line(
        ax,
        x,
        strategy_sortino,
        marker="D",
        color=strategy_light_blue,
        linestyle="-",
        label="Strategy Sortino",
    )
    _plot_finite_line(
        ax,
        x,
        benchmark_sharpe,
        marker="s",
        color=benchmark_orange,
        linestyle="--",
        label=f"{benchmark_label} Sharpe",
    )
    _plot_finite_line(
        ax,
        x,
        benchmark_sortino,
        marker="^",
        color=benchmark_light_orange,
        linestyle="--",
        label=f"{benchmark_label} Sortino",
    )
    ax.axhline(0.0, color="black", linewidth=0.8)
    ax.set_title(f"{scope_label} Risk-Adjusted Return: Strategy vs Benchmark")
    ax.set_ylabel("Ratio")
    ax.legend(ncol=2, loc="upper left")

    ax = axes[1, 1]
    for position, strategy_value, benchmark_value in zip(
        x,
        strategy_max_drawdown,
        benchmark_max_drawdown,
        strict=True,
    ):
        layers = sorted(
            (
                (abs(float(strategy_value)), float(strategy_value), strategy_blue),
                (abs(float(benchmark_value)), float(benchmark_value), benchmark_orange),
            ),
            key=lambda item: item[0],
            reverse=True,
        )
        for layer_index, (_, value, color) in enumerate(layers):
            ax.bar(
                position,
                value,
                width=0.72 if layer_index == 0 else 0.46,
                color=color,
                edgecolor="white",
                linewidth=0.7,
                zorder=2 + layer_index,
            )
    ax.axhline(0.0, color="black", linewidth=0.8)
    ax.set_title(f"{scope_label} Max Drawdown: Strategy vs Benchmark")
    ax.set_ylabel("Drawdown (more negative is worse)")
    ax.legend(
        handles=[
            Patch(facecolor=strategy_blue, label="Strategy MDD"),
            Patch(facecolor=benchmark_orange, label=f"{benchmark_label} MDD"),
        ],
        loc="lower left",
    )

    for ax in axes.ravel():
        ax.set_xticks(x)
        ax.set_xticklabels(labels, rotation=45, ha="right")
        ax.grid(True, axis="y", alpha=0.3)

    _safe_tight_layout()
    if experimental:
        fig.text(
            0.5,
            0.005,
            "* Latest-year experimental fold; validation and test windows overlap.",
            ha="center",
            color="#596273",
        )
        fig.subplots_adjust(bottom=0.11)
    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_first_year_turnover_concentration(
    fold_ids: list[int],
    all_first_year_turnovers: list[np.ndarray],
    all_first_year_weights: list[np.ndarray],
    output_path: str | Path | None = None,
    *,
    scope_label: str = "First Test Year",
    experimental_fold_ids: set[int] | None = None,
    weight_label: str = "Weight",
) -> None:
    """Plot first-test-year turnover and concentration by fold."""
    if not fold_ids:
        return

    experimental = {int(value) for value in experimental_fold_ids or set()}
    labels = [
        f"F{int(fold_id):02d}{'*' if int(fold_id) in experimental else ''}"
        for fold_id in fold_ids
    ]
    mean_turnover: list[float] = []
    mean_max_abs_weight: list[float] = []
    mean_hhi: list[float] = []
    for turnovers, weights in zip(all_first_year_turnovers, all_first_year_weights, strict=False):
        turnover_arr = _finite_values(turnovers)
        weight_arr = _finite_values(weights)
        mean_turnover.append(float(turnover_arr.mean()) if turnover_arr.size else 0.0)
        if weight_arr.size == 0:
            mean_max_abs_weight.append(0.0)
            mean_hhi.append(0.0)
            continue
        abs_weights = np.abs(weight_arr)
        gross = abs_weights.sum(axis=1, keepdims=True)
        shares = np.divide(abs_weights, np.maximum(gross, 1e-12))
        hhi = np.square(shares).sum(axis=1)
        mean_max_abs_weight.append(float(abs_weights.max(axis=1).mean()))
        mean_hhi.append(float(hhi.mean()))

    x = np.arange(len(labels), dtype=np.float64)
    fig, axes = plt.subplots(3, 1, figsize=_figsize_17_6(10.0), sharex=True)

    axes[0].bar(x, _finite_values(mean_turnover), color="tab:blue")
    axes[0].set_title(f"{scope_label} Mean Turnover")
    axes[0].set_ylabel("Turnover")

    axes[1].bar(x, _finite_values(mean_max_abs_weight), color="tab:purple")
    axes[1].set_title(f"{scope_label} Mean Max Absolute Single-Name {weight_label}")
    axes[1].set_ylabel(weight_label)

    axes[2].bar(x, _finite_values(mean_hhi), color="tab:brown")
    axes[2].set_title(f"{scope_label} Mean {weight_label} HHI")
    axes[2].set_ylabel("HHI")
    axes[2].set_xticks(x)
    axes[2].set_xticklabels(labels, rotation=45, ha="right")

    for ax in axes:
        ax.grid(True, axis="y", alpha=0.3)

    _safe_tight_layout()
    if experimental:
        fig.text(
            0.5,
            0.005,
            "* Latest-year experimental fold; validation and test windows overlap.",
            ha="center",
            color="#596273",
        )
        fig.subplots_adjust(bottom=0.09)
    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()


def plot_first_test_year_only(
    dates: np.ndarray,
    strategy_log_returns: np.ndarray,
    baseline_log_returns: np.ndarray,
    output_path: str | Path | None = None,
    *,
    scope_label: str = "Walkforward First Test Year Only",
    benchmark_label: str = "Benchmark",
) -> None:
    """Plot only the earliest first test year in walkforward evaluation."""
    if len(dates) == 0:
        return

    strategy = _clean_log_returns(strategy_log_returns)
    baseline = _clean_log_returns(baseline_log_returns)
    date_values = np.asarray(dates, dtype="datetime64[ns]")
    strategy_nav = _safe_equity_for_plot(strategy)
    baseline_nav = _safe_equity_for_plot(baseline)
    result = _build_plot_result(strategy, baseline)

    fig, ax = plt.subplots(figsize=_figsize_17_6())
    _plot_daily_equity_line(ax, date_values, strategy_nav, label="Strategy", linewidth=2.2)
    _plot_daily_equity_line(ax, date_values, baseline_nav, label=benchmark_label, linewidth=2.2)
    _annotate_max_drawdown_segment(ax, date_values, strategy_nav)
    ax.set_xlabel("Date")
    ax.set_ylabel("Cumulative NAV (log scale, start=1)")
    ax.set_title(scope_label)
    _configure_log_y_axis(ax, strategy_nav, baseline_nav)
    ax.axhline(y=1.0, color="black", linewidth=0.8)
    ax.grid(True, alpha=0.3, which="both")
    ax.legend()
    _add_metrics_box(ax, _format_risk_metrics_text(result))

    fig.autofmt_xdate()
    _safe_tight_layout()
    if output_path:
        _save_current_figure(output_path, dpi=150, bbox_inches="tight")
        print(f"Saved plot to {output_path}")
    plt.close()
