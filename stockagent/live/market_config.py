from __future__ import annotations

from dataclasses import dataclass, fields
from copy import deepcopy
from functools import lru_cache
import os
from pathlib import Path
from typing import Any
import shlex

import yaml

OPENING_OBSERVED_REFERENCE_POLICY = "observed_session_or_no_first_v1"
OPENING_PROVISIONAL_REFERENCE_POLICY = "known_prior_trade_provisional_v1"
SIGNAL_UPDATE_ONCE = "opening_once_v1"
SIGNAL_UPDATE_PROGRESSIVE = "progressive_open_reference_rebalance_v1"


def _yaml_generation(path: Path) -> tuple[int, int, int, int, int]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


@lru_cache(maxsize=128)
def _parsed_market_yaml(path_text: str, generation: tuple[int, ...]) -> Any:
    """Reuse parsing only for the same observed file, including selectors."""
    path = Path(path_text)
    if _yaml_generation(path) != generation:
        raise OSError(f"Market config changed before read: {path}")
    with path.open("r", encoding="utf-8") as handle:
        value = yaml.safe_load(handle) or {}
    if _yaml_generation(path) != generation:
        raise OSError(f"Market config changed during read: {path}")
    return value


def _read_market_yaml(path: Path) -> Any:
    path = path.absolute()
    generation = _yaml_generation(path)
    value = _parsed_market_yaml(str(path), generation)
    if _yaml_generation(path) != generation:
        raise OSError(f"Market config changed after read: {path}")
    # The selector consumes 'mode'; callers can also modify resolved configs.
    # Never expose the cached mapping or cache a whole cross-file catalog.
    return deepcopy(value)


def live_panel_disk_cache_root(*, repo_root: Path | None = None) -> Path:
    """Resolve the shared panel location without loading models or data.

    A relative environment override is intentionally relative to the process
    working directory, matching the live writer's original path contract.
    """
    configured = str(os.getenv("STOCKAGENT_LIVE_PANEL_CACHE_ROOT", "")).strip()
    if configured:
        path = Path(configured).expanduser()
        return path if path.is_absolute() else Path.cwd() / path
    root = repo_root if repo_root is not None else Path(__file__).resolve().parents[2]
    from stockagent.service_layout import service_path
    return service_path("live_signal_panels", area="cache", root=root)


@dataclass(slots=True)
class LiveMarketConfig:
    market: str
    label: str
    config_path: str
    enabled: bool = True
    market_type: str | None = None
    output_dir: str | None = None
    live_output_dir: str | None = None
    fold_id: int | None = None
    checkpoint_path: str | None = None
    weights_path: str | None = None
    model_selection_path: str | None = None
    model_scoped_live_output: bool = False
    model_candidate_output_dirs: tuple[str, ...] = ()
    model_candidate_config_paths: tuple[str, ...] = ()
    model_deployment_manifest: str | None = None
    model_auto_deploy: bool = False
    model_auto_deploy_interval_seconds: int = 60
    panel_date: str = "latest"
    price_source: str = "panel"
    prices_csv: str | None = None
    yahoo_chunk_size: int = 80
    device: str | None = None
    top_n: int = 20
    min_abs_delta: float = 0.001
    unsupported_message: str | None = None
    timezone: str = "Asia/Taipei"
    display_timezone: str = "Asia/Taipei"
    open_time: str | None = None
    close_time: str | None = None
    schedule_time: str | None = None
    preopen_prepare_time: str | None = None
    schedule_interval_minutes: int | None = None
    schedule_delay_seconds: int = 0
    summary_time: str | None = None
    data_ready_time: str | None = None
    freshness_max_lag_days: int = 1
    freshness_max_lag_minutes: int | None = None
    freshness_scan_limit: int = 0
    history_frequency: str = "daily"
    pre_signal_command: tuple[str, ...] = ()
    pre_signal_timeout_seconds: int = 900
    completed_session_command: tuple[str, ...] = ()
    completed_session_timeout_seconds: int = 900
    formal_history_timeout_seconds: int = 1800
    previous_signal_backfill_limit: int = 32
    holidays: tuple[str, ...] = ()
    benchmark_window_days: int = 20
    max_turnover_warning: float = 1.5
    max_top_weight_warning: float = 0.1
    max_gross_warning: float | None = None
    initial_capital: float | None = None
    current_capital: float | None = None
    day_trade_simulation_enabled: bool = False
    day_trade_opening_reference_policy: str = OPENING_OBSERVED_REFERENCE_POLICY
    day_trade_signal_update_policy: str = SIGNAL_UPDATE_ONCE
    day_trade_residual_margin_conversion: bool = False
    day_trade_terminal_liquidation_unlimited_capacity: bool = False
    day_trade_strict_intraday: bool = False
    day_trade_odd_lot_execution_policy: str = "reject"
    day_trade_margin_action_data_dir: str | None = None
    day_trade_simulation_state_dir: str | None = None
    day_trade_rule_data_dir: str | None = None
    day_trade_quote_interval_seconds: int = 60
    # Overnight paper execution deliberately has its own state and lifecycle.
    # The referenced checkpoint may still be a temporary tw_day_trade adapter,
    # but enabling this flag must never make the day-trade executor consume it.
    overnight_simulation_enabled: bool = False
    overnight_simulation_state_dir: str | None = None
    trader_role_ids: tuple[int, ...] = ()
    trader_role_names: tuple[str, ...] = ()

    def signal_kwargs(self, **overrides: Any) -> dict[str, Any]:
        values: dict[str, Any] = {
            "market": self.market,
            "market_label": self.label,
            "config_path": self.config_path,
            "output_dir": self.output_dir,
            "live_output_dir": self.live_output_dir,
            "fold_id": self.fold_id,
            "checkpoint_path": self.checkpoint_path,
            "weights_path": self.weights_path,
            "panel_date": self.panel_date,
            "price_source": self.price_source,
            "prices_csv": self.prices_csv,
            "yahoo_chunk_size": self.yahoo_chunk_size,
            "device": self.device,
            "top_n": self.top_n,
            "min_abs_delta": self.min_abs_delta,
            "benchmark_window_days": self.benchmark_window_days,
            "max_turnover_warning": self.max_turnover_warning,
            "max_top_weight_warning": self.max_top_weight_warning,
            "max_gross_warning": self.max_gross_warning,
            "data_timezone": self.timezone,
            "display_timezone": self.display_timezone,
            "daily_bar_time": self.close_time,
            "previous_signal_backfill_limit": self.previous_signal_backfill_limit,
            "day_trade_rule_data_dir": self.day_trade_rule_data_dir,
            "day_trade_opening_reference_policy": self.day_trade_opening_reference_policy,
            "day_trade_signal_update_policy": self.day_trade_signal_update_policy,
            "write": True,
        }
        for key, value in overrides.items():
            if value is not None:
                values[key] = value
        if (values.get("day_trade_model_observation") == "latest_quote"
                and "day_trade_opening_reference_policy" not in overrides):
            # An opening-only preference must not turn manual latest-price
            # or an overnight request into a previous-trade approximation.
            values["day_trade_opening_reference_policy"] = OPENING_OBSERVED_REFERENCE_POLICY
        if (values.get("price_source") == "panel"
                or values.get("day_trade_model_observation", "session_open") != "session_open"):
            # Warming and manual latest-tick previews are not opening cohorts.
            values["day_trade_signal_update_policy"] = SIGNAL_UPDATE_ONCE
        if (self.day_trade_signal_update_policy == SIGNAL_UPDATE_PROGRESSIVE
                and values.get("price_source") == "panel" and not values.get("write")
                and values.get("day_trade_model_observation", "session_open") == "session_open"):
            # Transport preparation is not a published/rebalanced cohort.
            # Do not retain CUDA inputs for modes that never use this policy.
            values["_prepare_progressive_opening_input"] = True
        return values


def _optional_int(value: Any) -> int | None:
    if value is None:
        return None
    text = str(value).strip()
    if text == "" or text.lower() in {"auto", "latest", "none", "null"}:
        return None
    return int(text)


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if text == "" or text.lower() in {"none", "null"}:
        return None
    return text


def _bool_value(value: Any, default: bool = False) -> bool:
    if value is None:
        return bool(default)
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on", "enabled"}:
        return True
    if text in {"0", "false", "no", "n", "off", "disabled"}:
        return False
    return bool(default)


def _optional_float(value: Any) -> float | None:
    if value is None:
        return None
    text = str(value).strip()
    if text == "" or text.lower() in {"auto", "none", "null"}:
        return None
    return float(text)


def _str_tuple(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, (list, tuple)):
        return tuple(str(item).strip() for item in value if str(item).strip())
    return tuple(item.strip() for item in str(value).split(",") if item.strip())


def _command_tuple(value: Any) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, (list, tuple)):
        return tuple(str(item) for item in value if str(item).strip())
    text = str(value).strip()
    if not text:
        return ()
    return tuple(shlex.split(text))


def _int_tuple(value: Any) -> tuple[int, ...]:
    out: list[int] = []
    for item in _str_tuple(value):
        try:
            out.append(int(item))
        except ValueError:
            continue
    return tuple(out)


_MARKET_CONFIG_ALIASES = {"id", "config", "checkpoint"}
_MODEL_SELECTION_KEYS = {
    "mode",
    "config_path",
    "output_dir",
    "fold_id",
    "checkpoint_path",
    "weights_path",
    "model_scoped_live_output",
    "model_candidate_output_dirs",
    "model_candidate_config_paths",
    "model_deployment_manifest",
    "model_auto_deploy_interval_seconds",
}


def _apply_model_selection(raw: dict[str, Any], *, market_config_path: Path) -> dict[str, Any]:
    selection_value = _optional_str(raw.get("model_selection_path"))
    if selection_value is None:
        return raw
    selection_path = Path(selection_value)
    if not selection_path.is_absolute():
        selection_path = market_config_path.parent / selection_path
    selection = _read_market_yaml(selection_path)
    if not isinstance(selection, dict):
        raise ValueError(f"Model selection config must be a YAML mapping: {selection_path}")
    unknown = sorted(str(key) for key in selection if key not in _MODEL_SELECTION_KEYS)
    if unknown:
        raise ValueError(
            f"Unknown model selection key(s) in {selection_path}: " + ", ".join(unknown)
        )
    mode = str(selection.pop("mode", "manual")).strip().lower()
    if mode not in {"manual", "auto"}:
        raise ValueError(f"Model selection mode must be manual or auto: {selection_path}")
    merged = dict(raw)
    merged.update(selection)
    merged["model_auto_deploy"] = mode == "auto"
    return merged


def _validate_market_config_keys(raw: dict[str, Any], *, path: Path) -> None:
    allowed = {item.name for item in fields(LiveMarketConfig)} | _MARKET_CONFIG_ALIASES
    unknown = sorted(str(key) for key in raw if key not in allowed)
    if unknown:
        raise ValueError(
            f"Unknown market config key(s) in {path}: " + ", ".join(unknown)
        )

    nested_keys: list[str] = []

    def collect_nested(value: Any, prefix: str) -> None:
        if isinstance(value, dict):
            for key, child in value.items():
                child_path = f"{prefix}.{key}"
                nested_keys.append(child_path)
                collect_nested(child, child_path)
        elif isinstance(value, (list, tuple)):
            for index, child in enumerate(value):
                collect_nested(child, f"{prefix}[{index}]")

    for key, value in raw.items():
        collect_nested(value, str(key))
    if nested_keys:
        raise ValueError(
            f"Nested market config key(s) are not supported in {path}: "
            + ", ".join(nested_keys)
        )


def load_market_config(path: str | Path) -> LiveMarketConfig:
    path = Path(path)
    raw = _read_market_yaml(path)
    if not isinstance(raw, dict):
        raise ValueError(f"Market config must be a YAML mapping: {path}")
    raw = _apply_model_selection(raw, market_config_path=path)
    _validate_market_config_keys(raw, path=path)

    market = str(raw.get("market") or raw.get("id") or path.stem).strip()
    if not market:
        raise ValueError(f"Market config missing market id: {path}")
    opening_reference_policy = str(raw.get("day_trade_opening_reference_policy") or OPENING_OBSERVED_REFERENCE_POLICY)
    if opening_reference_policy not in {OPENING_OBSERVED_REFERENCE_POLICY, OPENING_PROVISIONAL_REFERENCE_POLICY}:
        raise ValueError(f"Unsupported day_trade_opening_reference_policy: {opening_reference_policy!r}")
    signal_update_policy = str(raw.get("day_trade_signal_update_policy") or SIGNAL_UPDATE_ONCE)
    if signal_update_policy not in {SIGNAL_UPDATE_ONCE, SIGNAL_UPDATE_PROGRESSIVE}:
        raise ValueError(f"Unsupported day_trade_signal_update_policy: {signal_update_policy!r}")
    if signal_update_policy == SIGNAL_UPDATE_PROGRESSIVE and (
            not _bool_value(raw.get("day_trade_simulation_enabled"), False)
            or opening_reference_policy != OPENING_PROVISIONAL_REFERENCE_POLICY):
        raise ValueError("progressive signals require day-trade paper mode and provisional references")

    return LiveMarketConfig(
        market=market,
        label=str(raw.get("label") or market),
        config_path=str(raw.get("config_path") or raw.get("config") or "configs/markets/tw.yaml"),
        enabled=_bool_value(raw.get("enabled"), True),
        market_type=_optional_str(raw.get("market_type")),
        output_dir=_optional_str(raw.get("output_dir")),
        live_output_dir=_optional_str(raw.get("live_output_dir")),
        fold_id=_optional_int(raw.get("fold_id")),
        checkpoint_path=_optional_str(raw.get("checkpoint_path") or raw.get("checkpoint")),
        weights_path=_optional_str(raw.get("weights_path")),
        model_selection_path=_optional_str(raw.get("model_selection_path")),
        model_scoped_live_output=_bool_value(raw.get("model_scoped_live_output"), False),
        model_candidate_output_dirs=_str_tuple(raw.get("model_candidate_output_dirs")),
        model_candidate_config_paths=_str_tuple(raw.get("model_candidate_config_paths")),
        model_deployment_manifest=_optional_str(raw.get("model_deployment_manifest")),
        model_auto_deploy=_bool_value(raw.get("model_auto_deploy"), False),
        model_auto_deploy_interval_seconds=max(
            10, int(raw.get("model_auto_deploy_interval_seconds") or 60)
        ),
        panel_date=str(raw.get("panel_date") or "latest"),
        price_source=str(raw.get("price_source") or "panel"),
        prices_csv=_optional_str(raw.get("prices_csv")),
        yahoo_chunk_size=int(raw.get("yahoo_chunk_size") or 80),
        device=_optional_str(raw.get("device")),
        top_n=int(raw.get("top_n") or 20),
        min_abs_delta=float(raw.get("min_abs_delta") if raw.get("min_abs_delta") is not None else 0.001),
        unsupported_message=_optional_str(raw.get("unsupported_message")),
        timezone=str(raw.get("timezone") or "Asia/Taipei"),
        display_timezone=str(raw.get("display_timezone") or "Asia/Taipei"),
        open_time=_optional_str(raw.get("open_time")),
        close_time=_optional_str(raw.get("close_time")),
        schedule_time=_optional_str(raw.get("schedule_time")),
        preopen_prepare_time=_optional_str(raw.get("preopen_prepare_time")),
        schedule_interval_minutes=_optional_int(raw.get("schedule_interval_minutes")),
        schedule_delay_seconds=int(raw.get("schedule_delay_seconds") or 0),
        summary_time=_optional_str(raw.get("summary_time")),
        data_ready_time=_optional_str(raw.get("data_ready_time")),
        freshness_max_lag_days=int(raw.get("freshness_max_lag_days") or 1),
        freshness_max_lag_minutes=_optional_int(raw.get("freshness_max_lag_minutes")),
        freshness_scan_limit=int(raw.get("freshness_scan_limit") or 0),
        history_frequency=str(raw.get("history_frequency") or "daily"),
        pre_signal_command=_command_tuple(raw.get("pre_signal_command")),
        pre_signal_timeout_seconds=int(raw.get("pre_signal_timeout_seconds") or 900),
        completed_session_command=_command_tuple(
            raw.get("completed_session_command")
        ),
        completed_session_timeout_seconds=int(
            raw.get("completed_session_timeout_seconds") or 900
        ),
        formal_history_timeout_seconds=max(
            60, int(raw.get("formal_history_timeout_seconds") or 1800)
        ),
        previous_signal_backfill_limit=max(
            0, int(raw.get("previous_signal_backfill_limit") or 32)
        ),
        holidays=_str_tuple(raw.get("holidays")),
        benchmark_window_days=int(raw.get("benchmark_window_days") or 20),
        max_turnover_warning=float(raw.get("max_turnover_warning") or 1.5),
        max_top_weight_warning=float(raw.get("max_top_weight_warning") or 0.1),
        max_gross_warning=_optional_float(raw.get("max_gross_warning")),
        initial_capital=_optional_float(raw.get("initial_capital")),
        current_capital=_optional_float(raw.get("current_capital")),
        day_trade_simulation_enabled=_bool_value(
            raw.get("day_trade_simulation_enabled"), False
        ),
        day_trade_opening_reference_policy=opening_reference_policy,
        day_trade_signal_update_policy=signal_update_policy,
        day_trade_residual_margin_conversion=_bool_value(raw.get("day_trade_residual_margin_conversion"), False),
        day_trade_terminal_liquidation_unlimited_capacity=_bool_value(
            raw.get("day_trade_terminal_liquidation_unlimited_capacity"), False
        ),
        day_trade_strict_intraday=_bool_value(raw.get("day_trade_strict_intraday"), False),
        day_trade_odd_lot_execution_policy=str(raw.get("day_trade_odd_lot_execution_policy") or "reject"),
        day_trade_margin_action_data_dir=raw.get("day_trade_margin_action_data_dir") or None,
        day_trade_simulation_state_dir=_optional_str(
            raw.get("day_trade_simulation_state_dir")
        ),
        day_trade_rule_data_dir=_optional_str(raw.get("day_trade_rule_data_dir")),
        day_trade_quote_interval_seconds=max(
            1, int(raw.get("day_trade_quote_interval_seconds") or 60)
        ),
        overnight_simulation_enabled=_bool_value(
            raw.get("overnight_simulation_enabled"), False
        ),
        overnight_simulation_state_dir=_optional_str(
            raw.get("overnight_simulation_state_dir")
        ),
        trader_role_ids=_int_tuple(raw.get("trader_role_ids")),
        trader_role_names=_str_tuple(raw.get("trader_role_names")),
    )


def load_market_configs(directory: str | Path) -> dict[str, LiveMarketConfig]:
    root = Path(directory)
    configs: dict[str, LiveMarketConfig] = {}
    if not root.exists():
        return configs
    for path in sorted(root.glob("*.yaml")) + sorted(root.glob("*.yml")):
        cfg = load_market_config(path)
        configs[cfg.market] = cfg
    return configs


def enabled_day_trade_markets(directory: str | Path) -> tuple[str, ...]:
    """One configured account set for the engine, guardian, and cold drills."""
    markets = tuple(sorted(
        name for name, cfg in load_market_configs(directory).items()
        if cfg.enabled and cfg.day_trade_simulation_enabled
    ))
    if not markets:
        raise ValueError(f"no enabled day-trade accounts in {directory}")
    return markets


def resolved_live_output_dir(config: LiveMarketConfig) -> Path:
    """Return the same model-scoped signal root used by every live consumer."""

    base = Path(
        config.live_output_dir or f"artifacts/live_signals/{config.market}"
    )
    if not config.model_scoped_live_output:
        return base
    output_name = Path(str(config.output_dir or "")).name
    if not output_name or config.fold_id is None:
        return base
    scope = Path(output_name) / f"fold_{int(config.fold_id):02d}"
    if tuple(base.parts[-len(scope.parts) :]) != scope.parts:
        base /= scope
    return base
