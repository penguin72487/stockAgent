#!/usr/bin/env python3
"""Plan or atomically apply a TW day-trade strategy replacement or addition.

The stable paper-market ID is the public identity.  This workflow replaces only
that market's historical signal decisions, keeps every other mode pinned to the
current source ledger, rebuilds all modes into an isolated candidate, requires
receipt-backed 09:01..13:30 minute curves, and promotes by atomic directory
exchange. An explicit --add-mode instead retains current account states and
decision/execution bytes, validates one independent replay and appends it to an
isolated union before the same promotion. It never submits a production order.
An explicit --history-extension accepts an already rebuilt candidate, retains
every existing signal decision, and permits only an earlier missing prefix.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager, redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import date, datetime, time, timedelta
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import shlex
import stat
import subprocess
import sys
import tempfile
import time as wall_time
from typing import Any, Mapping, Sequence
import urllib.parse
import uuid
from zoneinfo import ZoneInfo

import yaml


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.deploy_tw_day_trade_multi_basis_22_history import (  # noqa: E402
    _atomic_json,
    _json_get,
    _object,
    _restart_and_wait_active,
    _run,
    _visible_history_dates,
    _wait_active,
)
from stockagent.live.market_config import (  # noqa: E402
    load_market_config,
    resolved_live_output_dir,
)

TAIPEI = ZoneInfo("Asia/Taipei")
DEFAULT_MARKET_CONFIG = Path(
    "services/discord_bot/markets/tw_day_trade_multi_basis_projection_l1_gelu.yaml"
)
DEFAULT_START_DATE = date(2026, 2, 25)
DEFAULT_LIVE_DIR = Path("artifacts/live/tw_day_trade_simulation")
DEFAULT_TW_PUBLIC_DIR = Path("/srv/stockagent-live/data_tw_public")
DEFAULT_OPERATIONS_ROOT = Path("artifacts/operations/tw_day_trade_strategy_switch")
SIMULATION_SERVICE = "stockagent-tw-day-trade-simulation.service"
DISCORD_SERVICE = "stockagent-discord-bot.service"
PUBLIC_SERVICE = "stockagent-public-dashboards.service"
DISCORD_STATUS_PATH = Path("artifacts/discord_bot/service_status.json")


def _resolved(path: Path) -> Path:
    return path if path.is_absolute() else (REPO_ROOT / path).resolve()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "apply", "verify", "status"))
    parser.add_argument("--market-config", type=Path, default=DEFAULT_MARKET_CONFIG)
    parser.add_argument("--start-date", default=None,
                        help="Explicit first trading day; new-mode additions default to the first receipt-verified completed session of this Taipei calendar year.")
    parser.add_argument("--end-date", default="latest")
    parser.add_argument("--accepted-repair-manifest", action="append", type=Path, default=[],
                        help="Receipt-backed original/repair signal lineage, validated before planning and replay.")
    parser.add_argument("--history-extension", action="store_true",
                        help="Extend the earlier missing history only; retain all existing signal decisions and strategy identities.")
    parser.add_argument("--prepared-candidate", type=Path,
                        help="Fully rebuilt and minute-validated isolated history candidate; requires --history-extension.")
    parser.add_argument("--add-mode", action="store_true", help="Add an independent paper mode; retain all current accounts and execution bytes.")
    parser.add_argument("--historical-full-fill-0901", action="store_true",
                        help="Explicit addition-only historical scenario: a full legal NAV-funded target at sourced 09:01 prices; no liquidity or broker-fill claim. Keep this flag for verify.")
    parser.add_argument("--staged-signal-root", type=Path, help="Reuse an isolated signal root only after full checkpoint/session validation; addition only.")
    parser.add_argument("--prepared-addition-component", type=Path,
                        help="Reuse one independently audited new-mode replay; requires staged signals and --add-mode.")
    parser.add_argument("--allow-provisional-addition-history", action="store_true",
                        help="Explicitly authorize disclosed source-incomplete research history for the new mode only; never changes live execution.")
    parser.add_argument("--recover-retained-cash-curve-gaps", action="store_true",
                        help="Addition only: derive proven cash-only missed-session valuations and separately verify eligible opening projections; never add a trade.")
    parser.add_argument("--recover-retained-verified-flat-gaps", action="store_true",
                        help="Prepared addition only: repair deficient flat-boundary valuation sessions and extend verified benchmarks without changing prior executions.")
    parser.add_argument("--provisional-opening-cost-valuation", action="append", default=[],
                        metavar="MARKET:YYYY-MM-DD:SYMBOL",
                        help="Explicitly authorize named retained 09:01 cost valuations only; preserve executions and disclose missing market prices.")
    parser.add_argument("--provisional-opening-first-bar-valuation", action="append", default=[],
                        metavar="MARKET:YYYY-MM-DD:SYMBOL",
                        help="Authorize named retained opening valuations using later first observed bars, with original bar clocks and unchanged executions.")
    parser.add_argument("--resume-addition-candidate", type=Path,
                        help="Revalidate an exact failed, unpromoted additive candidate; preserve any provably unfunded aborted activation.")
    parser.add_argument("--rebuild-resumed-addition", action="store_true",
                        help="Preserve the failed candidate and rebuild its independent replay/curves from fresh pinned source bytes.")
    parser.add_argument("--expected-initial-capital", type=float, default=10_000_000.0)
    parser.add_argument(
        "--candidate-preflight", action="store_true",
        help="Read-only plan for a disabled independent candidate; reports blockers and never authorizes replacement apply.",
    )
    parser.add_argument(
        "--expected-artifact-root", type=Path,
        help="Require this exact training artifact after model-selector resolution; never substitute a similarly named run.",
    )
    parser.add_argument(
        "--markets-dir", type=Path, default=Path("services/discord_bot/markets")
    )
    parser.add_argument("--live-dir", type=Path, default=DEFAULT_LIVE_DIR)
    parser.add_argument("--tw-public-dir", type=Path, default=DEFAULT_TW_PUBLIC_DIR)
    parser.add_argument("--operations-root", type=Path, default=DEFAULT_OPERATIONS_ROOT)
    return parser


def _checked_args() -> argparse.Namespace:
    args = build_parser().parse_args()
    if args.historical_full_fill_0901 and not args.add_mode:
        raise ValueError("--historical-full-fill-0901 requires --add-mode; never changes live execution")
    if args.prepared_candidate and not args.history_extension:
        raise ValueError("--prepared-candidate requires --history-extension")
    if args.history_extension and (args.add_mode or args.candidate_preflight or args.staged_signal_root
                                   or args.resume_addition_candidate or args.rebuild_resumed_addition
                                   or args.prepared_addition_component or args.allow_provisional_addition_history):
        raise ValueError("history extension cannot be combined with strategy addition/replacement inputs")
    if args.staged_signal_root and not args.add_mode:
        raise ValueError("--staged-signal-root requires --add-mode")
    if args.recover_retained_cash_curve_gaps and (not args.add_mode or args.action not in {"plan", "apply"}):
        raise ValueError("--recover-retained-cash-curve-gaps requires additive plan/apply")
    if args.recover_retained_verified_flat_gaps and (not args.add_mode or not args.prepared_addition_component
            or args.recover_retained_cash_curve_gaps or args.action not in {"plan", "apply"}):
        raise ValueError("--recover-retained-verified-flat-gaps requires prepared additive plan/apply and excludes alternate curve recovery")
    if args.provisional_opening_cost_valuation and not (
            args.add_mode and args.recover_retained_cash_curve_gaps and args.action in {"plan", "apply"}):
        raise ValueError("provisional retained cost valuation requires additive cash/curve recovery plan/apply")
    if args.provisional_opening_first_bar_valuation and not (
            args.add_mode and args.recover_retained_cash_curve_gaps and args.action in {"plan", "apply"}):
        raise ValueError("provisional first-bar valuation requires additive cash/curve recovery plan/apply")
    if args.provisional_opening_cost_valuation and args.provisional_opening_first_bar_valuation:
        raise ValueError("first-bar and cost valuation policies cannot be mixed")
    if args.prepared_addition_component and (
        not args.add_mode or not args.staged_signal_root or args.resume_addition_candidate
        or args.historical_full_fill_0901 or args.action not in {"plan", "apply"}
    ):
        raise ValueError("--prepared-addition-component requires --add-mode and --staged-signal-root, without resume or alternate replay")
    if args.allow_provisional_addition_history and not (args.prepared_addition_component or args.resume_addition_candidate):
        raise ValueError("--allow-provisional-addition-history requires --prepared-addition-component or --resume-addition-candidate")
    if args.resume_addition_candidate and (not args.add_mode or args.action not in {"plan", "apply"}):
        raise ValueError("--resume-addition-candidate requires additive plan/apply")
    if args.rebuild_resumed_addition and not args.resume_addition_candidate:
        raise ValueError("--rebuild-resumed-addition requires --resume-addition-candidate")
    if args.candidate_preflight and args.action != "plan":
        raise ValueError("--candidate-preflight is read-only and supports plan only")
    return args


def _prepare_action() -> argparse.Namespace | None:
    args = _checked_args()
    if args.action != "status":
        return args
    market = load_market_config(_resolved(args.market_config)).market
    status_path = _resolved(args.operations_root) / market / "status.json"
    print(json.dumps(_object(status_path), ensure_ascii=False, indent=2, sort_keys=True))
    return None


# A durable status receipt needs only the selector and snapshot reader. Keep
# one argument validator for all actions, before importing replay and feeds.
_cli_args = _prepare_action() if __name__ == "__main__" else None
if __name__ == "__main__" and _cli_args is None:
    raise SystemExit(0)


from downloader.artifact_io import atomic_write_text  # noqa: E402

from downloader.download_tw_public_data import _validated_taiex_session_dates  # noqa: E402
from scripts.rebuild_tw_day_trade_open_price_replay import (  # noqa: E402
    _latest_valid_signal,
    _resolve_source_signal_pins,
    _sha256,
    _source_ledger_signal_artifacts,
    _source_ledger_signal_ids,
)
from scripts.run_tw_day_trade_simulation import (  # noqa: E402
    _mode_specs,
    _require_supported_paper_accounting,
)
from scripts.reload_tw_day_trade_services_if_flat import fresh as _require_fresh_receipt  # noqa: E402
from stockagent.config import load_config  # noqa: E402
from stockagent.data.tw_price_rules import TW_ORDER_PRICE_CONTRACT_VERSION  # noqa: E402
from stockagent.live.market_status import short_file_fingerprint, tw_stock_day_decision  # noqa: E402
from stockagent.live.paper_validation_hash import paper_input_sha256, validation_hash_scope  # noqa: E402
from stockagent.live.feature_source_contract import (  # noqa: E402
    inspect_live_feature_source,
    require_live_feature_source,
)
from stockagent.live.tw_day_trade_simulation import (  # noqa: E402
    REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL,
    REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
)


def _require_requested_artifact(
    market_config: Any, expected_artifact_root: Path | None
) -> dict[str, Any] | None:
    """Bind an explicit user request before trusting a stable market alias.

    The selector can override the YAML's visible checkpoint/output fields.
    Similar model labels or architecture names are not artifact identities.
    Existing lifecycle and checkpoint checks still own artifact acceptance.
    """
    if expected_artifact_root is None:
        return None
    requested = _resolved(expected_artifact_root).resolve()
    if not requested.is_dir():
        raise FileNotFoundError(f"requested training artifact is unavailable: {requested}")
    selected = _resolved(Path(str(market_config.output_dir or ""))).resolve()
    if selected != requested:
        raise ValueError(
            "requested training artifact differs from resolved model selection: "
            f"requested={requested} selected={selected}"
        )
    if market_config.fold_id is None:
        raise ValueError("requested training artifact requires an explicit fold_id")
    expected_checkpoint = requested / f"fold_{int(market_config.fold_id):02d}" / "checkpoint_best.pt"
    selected_checkpoint = _resolved(Path(str(market_config.checkpoint_path or ""))).resolve()
    if selected_checkpoint != expected_checkpoint.resolve():
        raise ValueError(
            "selected checkpoint does not belong to the requested training artifact: "
            f"selected={selected_checkpoint} expected={expected_checkpoint}"
        )
    if not expected_checkpoint.is_file():
        raise FileNotFoundError(expected_checkpoint)
    return {
        "requested_artifact_root": str(requested),
        "selected_artifact_root": str(selected),
        "checkpoint_sha256": _sha256(expected_checkpoint),
        "identity_matches": True,
        "training_execution_parity_proven": False,
    }


def _latest_completed_session(
    *, tw_public_dir: Path, start_date: date
) -> tuple[date, list[date], str]:
    # The legacy Parquet can intentionally remain at an older date after the
    # working generation is advanced. Only use the receipt to bound the read;
    # the canonical verifier still authenticates the selected data generation.
    summary_path = tw_public_dir / "twse_taiex_ohlc.summary.json"
    try:
        archive_end = date.fromisoformat(str(_object(summary_path)["effective_end_date"])[:10])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"invalid official TAIEX coverage receipt: {summary_path}") from exc
    now = datetime.now(TAIPEI)
    completed_cap = now.date()
    if now.weekday() < 5 and now.timetz().replace(tzinfo=None) < time(13, 40):
        completed_cap -= timedelta(days=1)
    coverage_end = min(archive_end, completed_cap)
    sessions, calendar_sha256 = _validated_taiex_session_dates(
        tw_public_dir, start_date, coverage_end
    )
    completed = sorted(day for day in sessions if day <= completed_cap)
    if not completed:
        raise RuntimeError("no receipt-verified completed TAIEX sessions in range")
    return completed[-1], completed, calendar_sha256


def _requested_start_date(args: argparse.Namespace, *, observed: datetime | None = None) -> date:
    """Default additions to this year's first verified completed session.

    An explicit date is always honored; existing replacement/history-extension
    defaults are unchanged. No calendar day is invented when source evidence
    for the new year has not yet arrived.
    """
    if args.start_date is not None:
        return date.fromisoformat(args.start_date)
    if not (getattr(args, "add_mode", False) or getattr(args, "candidate_preflight", False)):
        return DEFAULT_START_DATE
    if observed is not None and (observed.tzinfo is None or observed.utcoffset() is None):
        raise ValueError("candidate observation time must be timezone-aware")
    now = (observed or datetime.now(TAIPEI)).astimezone(TAIPEI)
    start_of_year = date(now.year, 1, 1)
    _, sessions, _ = _latest_completed_session(
        tw_public_dir=_resolved(args.tw_public_dir), start_date=start_of_year,
    )
    if not sessions or sessions[0] < start_of_year or sessions[0].year != now.year:
        raise RuntimeError("no receipt-verified completed TAIEX session in the current year")
    return sessions[0]


def _active_specs(markets_dir: Path, *, live_dir: Path | None = None) -> tuple[list[Any], dict[str, Any], list[str]]:
    specs, configs, errors = _mode_specs(markets_dir, include_disabled=False,
        promoted_research_state_dir=_resolved(live_dir or DEFAULT_LIVE_DIR))
    if errors:
        raise RuntimeError(f"mode configuration errors: {errors}")
    if not specs:
        raise RuntimeError("no enabled TW day-trade paper modes")
    markets = [spec.market for spec in specs]
    if len(markets) != len(set(markets)):
        raise RuntimeError("duplicate active paper market IDs")
    return specs, configs, markets


def _market_config_paths(markets_dir: Path) -> dict[str, Path]:
    resolved: dict[str, Path] = {}
    for path in sorted(markets_dir.glob("*.yaml")) + sorted(markets_dir.glob("*.yml")):
        config = load_market_config(path)
        if config.market in resolved:
            raise RuntimeError(f"duplicate market config for {config.market}")
        resolved[config.market] = path.resolve()
    return resolved


def _flat_live_state(live_dir: Path, expected_markets: set[str]) -> dict[str, Any]:
    state_path = live_dir / "state.json"
    state = _object(state_path)
    modes = state.get("modes") or {}
    if set(modes) != expected_markets:
        raise RuntimeError(
            "live mode set differs from enabled config: "
            f"live={sorted(modes)} expected={sorted(expected_markets)}"
        )
    # The same check is applied by merge, retained-account readback and final
    # candidate validation; a plan must not be more permissive than cutover.
    from stockagent.live.day_trade_addition import _flat
    try:
        _flat(state)
        from scripts.repair_tw_day_trade_flat_opening import _require_evidenced_cutover_orders
        from scripts.reload_tw_day_trade_services_if_flat import terminal_entry_price_rejection
        _require_evidenced_cutover_orders(
            state, live_dir / "events.jsonl", now=datetime.now(TAIPEI),
            terminal_entry_validator=terminal_entry_price_rejection,
            promoted_replay_state_dir=live_dir,
        )
    except ValueError as exc:
        raise RuntimeError(f"refusing strategy cutover: {exc}") from exc
    return {
        "path": str(state_path),
        "updated_at": state.get("updated_at"),
        "mode_count": len(modes),
        "flat_markets": sorted(modes),
    }


def _require_research_cost_identity(mode_contract: Mapping[str, Any], experiment: Any) -> None:
    """A selector cannot erase or invent the completed run's close expense."""
    configured = float(experiment.trading.tw_day_trade_short_limit_up_penalty_rate)
    details = mode_contract.get("mode_details") or {}
    if not isinstance(details, Mapping):
        raise ValueError("mode artifact has an invalid research cost contract")
    penalty = details.get("short_limit_up_close_penalty")
    if penalty is None:
        if configured != 0.0:
            raise ValueError("research close penalty is absent from the selected artifact")
        return
    if not isinstance(penalty, Mapping):
        raise ValueError("mode artifact has an invalid research close penalty")
    rate = penalty.get("rate")
    if (isinstance(rate, bool) or not isinstance(rate, (int, float))
            or not math.isfinite(rate) or not 0.0 < rate <= 1.0
            or penalty.get("contract") != "official_limit_up_close_source_residual_short_expense_v1"
            or penalty.get("assessment") != "after_source_capacity_before_synthetic_terminal_liquidation"
            or penalty.get("base") != "uncovered_short_shares_times_official_close"
            or penalty.get("research_only") is not True):
        raise ValueError("mode artifact has an invalid research close penalty")
    if configured != float(rate):
        raise ValueError("research close penalty differs between artifact and selected configuration")


def _native_research_accounting_capability(*, retain_research_admissions: bool = False) -> dict[str, Any]:
    """Require the running pinned engine, not just workspace code, to support admission."""
    from stockagent.live.service_code_release import (
        configured_release, native_owner_pid, run_in_namespace, verify_owner_namespace,
    )

    release = configured_release(REPO_ROOT, role="engine")
    if release is None:
        raise ValueError("research cost requires a verified pinned native engine release")
    release = Path(release).resolve(strict=True)
    pid = native_owner_pid(REPO_ROOT, role="engine")
    verify_owner_namespace(release, REPO_ROOT, pid, role="engine")
    code = ("from scripts.run_tw_day_trade_simulation import PROMOTED_RESEARCH_ACCOUNTING_CAPABILITY; "
            "print('RESEARCH_ACCOUNTING_CAPABILITY=' + PROMOTED_RESEARCH_ACCOUNTING_CAPABILITY)")
    if retain_research_admissions:
        code += "; from stockagent.live.day_trade_addition import _research_promotion_pair"
    probe = run_in_namespace(release, REPO_ROOT, ["-c", code], timeout=90)
    capability = "promoted_research_paper_accounting_admission_v1"
    markers = [line for line in probe.stdout.splitlines() if line.startswith("RESEARCH_ACCOUNTING_CAPABILITY=")]
    if probe.returncode != 0 or markers != ["RESEARCH_ACCOUNTING_CAPABILITY=" + capability]:
        raise ValueError("the running engine does not yet support promoted research accounting")
    if (configured_release(REPO_ROOT, role="engine") != release
            or native_owner_pid(REPO_ROOT, role="engine") != pid):
        raise RuntimeError("native engine identity changed during research capability probe")
    verify_owner_namespace(release, REPO_ROOT, pid, role="engine")
    return {"contract": capability, "engine_release": str(release),
            "engine_release_sha256": _sha256(release), "native_engine_pid": pid,
            "native_data_or_warmup_readiness_claimed": False,
            **({"retained_research_admissions": True} if retain_research_admissions else {})}


def _fold_lifecycle_evidence(
    *, market_config: Any, market_config_path: Path, checkpoint: Path,
    experiment: Any | None = None,
) -> dict[str, Any]:
    if market_config.fold_id is None:
        raise ValueError("strategy replacement requires an explicit fold_id")
    configured_output = _resolved(Path(str(market_config.output_dir or "")))
    expected_fold_dir = configured_output / f"fold_{int(market_config.fold_id):02d}"
    if checkpoint.parent.resolve() != expected_fold_dir.resolve():
        raise ValueError(
            "checkpoint is outside the configured immutable fold: "
            f"checkpoint={checkpoint} expected_fold={expected_fold_dir}"
        )
    complete_path = checkpoint.parent / "fold_complete.json"
    mode_contract_path = checkpoint.parent / "mode_artifact_contract.json"
    weights = _resolved(Path(str(market_config.weights_path or "")))
    for path in (complete_path, mode_contract_path, weights):
        if not path.is_file():
            raise FileNotFoundError(path)
    complete = _object(complete_path)
    mode_contract = _object(mode_contract_path)
    if (
        str(complete.get("status") or "") != "complete"
        or int(complete.get("fold_id") or -1) != int(market_config.fold_id)
        or str(complete.get("checkpoint_path") or "") != checkpoint.name
    ):
        raise ValueError(f"invalid fold completion contract: {complete_path}")
    if str(mode_contract.get("execution_mode") or "") != "tw_day_trade":
        raise ValueError(f"wrong mode artifact contract: {mode_contract_path}")
    if experiment is not None:
        _require_research_cost_identity(mode_contract, experiment)
    selection = Path(str(market_config.model_selection_path or ""))
    if not selection.is_absolute():
        selection = (market_config_path.parent / selection).resolve()
    if not selection.is_file():
        raise FileNotFoundError(selection)
    return {
        "fold_complete_path": str(complete_path),
        "fold_complete_sha256": _sha256(complete_path),
        "fold_status": complete.get("status"),
        "fold_id": complete.get("fold_id"),
        "test_date_start": complete.get("test_date_start"),
        "test_date_end": complete.get("test_date_end"),
        "mode_artifact_contract_path": str(mode_contract_path),
        "mode_artifact_contract_sha256": _sha256(mode_contract_path),
        "execution_mode": mode_contract.get("execution_mode"),
        "decision_clock": mode_contract.get("decision_clock"),
        "execution_clock": mode_contract.get("execution_clock"),
        "weights_path": str(weights),
        "weights_sha256": _sha256(weights),
        "model_selection_path": str(selection),
        "model_selection_sha256": _sha256(selection),
    }


def _accepted_model_signal_mirror(
    target: Mapping[str, Any], *, session_date: str, market: str,
    live_output: Path, component: Path, accepted: Mapping[str, Any],
) -> Path:
    """Read canonical copies without rewriting the pinned staging lineage."""
    receipt_hash = str(accepted.get("rebuild_receipt_sha256") or "")
    if not receipt_hash or paper_input_sha256(component / "rebuild_receipt.json") != receipt_hash:
        raise ValueError("accepted signal component changed")
    pins = ((accepted.get("signal_ledger_validation") or {}).get("provisional_signal_lineage") or {}).get("source_hashes") or {}
    signal_id = str(target.get("signal_id") or "")
    if not signal_id or Path(signal_id).name != signal_id or signal_id in {".", ".."} or target.get("market") != market:
        raise ValueError("accepted signal mirror has a different identity")
    source = Path(str(target.get("summary_path") or "")).resolve(strict=True)
    stamp = datetime.fromisoformat(source.parent.parent.name)
    if (source.name != "summary.json" or source.parent.name != signal_id
            or stamp.tzinfo is None or stamp.date().isoformat() != session_date):
        raise ValueError("accepted signal mirror has a different session path")
    root = live_output.resolve(strict=True)
    directory = root / source.parent.parent.name / signal_id
    for field in ("summary", "weights"):
        original = Path(str(target.get(field + "_path") or "")).resolve(strict=True)
        digest = str(target.get(field + "_sha256") or "")
        mirror = (directory / original.name).resolve(strict=True)
        if (original.parent != source.parent or len(digest) != 64
                or pins.get(str(original)) != digest or _sha256(original) != digest
                or not mirror.is_relative_to(root) or _sha256(mirror) != digest):
            raise ValueError("accepted signal mirror differs from pinned source bytes")
    return directory / "summary.json"


@validation_hash_scope()
def _current_deployment_evidence(
    *,
    live_dir: Path,
    market: str,
    live_output: Path,
    checkpoint_fingerprint: str,
    initial_capital_twd: float,
    start_date: date,
    end_date: date,
    session_count: int,
    expected_minute_rows: int,
    required_replay_entry_contract: str = REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
) -> dict[str, Any]:
    reasons: list[str] = []
    try:
        promotion = _object(live_dir / "promotion_receipt.json")
        rebuild = _object(live_dir / "rebuild_receipt.json")
        state = _object(live_dir / "state.json")
    except (FileNotFoundError, json.JSONDecodeError, ValueError) as exc:
        return {"matches": False, "reasons": [f"missing_receipt:{type(exc).__name__}"]}

    acceptance = promotion.get("acceptance") or {}
    minute = acceptance.get("minute_curve_validation") or {}
    session_dates = [str(value) for value in acceptance.get("session_dates") or ()]
    if (
        len(session_dates) != session_count
        or not session_dates
        or session_dates[0] != start_date.isoformat()
        or session_dates[-1] != end_date.isoformat()
    ):
        reasons.append("promoted_session_range_mismatch")
    if int(minute.get("validated_rows") or 0) != expected_minute_rows:
        reasons.append("promoted_minute_rows_mismatch")
    if int(minute.get("unverified_historical_interior_rows") or 0) != 0:
        reasons.append("unverified_minute_rows_present")
    from stockagent.live.day_trade_addition import CONTRACT as ADDITION_CONTRACT, evidence_path
    is_addition = rebuild.get("contract") == ADDITION_CONTRACT and rebuild.get("added_market") == market
    if is_addition:
        component = evidence_path(live_dir, rebuild["new_mode_component"])
        component_rebuild = _object(component / "rebuild_receipt.json")
    else:
        component_rebuild = rebuild
    source_ledger = component_rebuild.get("source_signal_ledger") or {}
    if not is_addition and market not in set(source_ledger.get("replacement_signal_markets") or ()):
        reasons.append("target_market_was_not_explicitly_replaced")
    replay_entry_contract = str(
        (component_rebuild.get("replay_contract") or {}).get("entry") or ""
    )
    if replay_entry_contract != required_replay_entry_contract:
        reasons.append("replay_entry_contract_version_mismatch")
    price_contract = (component_rebuild.get("replay_contract") or {}).get("order_price_contract_version")
    if type(price_contract) is not int or price_contract != TW_ORDER_PRICE_CONTRACT_VERSION:
        reasons.append("order_price_contract_version_mismatch")
    mode = (state.get("modes") or {}).get(market) or {}
    if float(mode.get("initial_capital_twd") or 0.0) != initial_capital_twd:
        reasons.append("initial_capital_mismatch")

    summary_count = 0
    mirrored_count = 0
    observed_fingerprints: set[str] = set()
    for session in component_rebuild.get("sessions") or ():
        target = next(
            (
                item
                for item in session.get("modes") or ()
                if str(item.get("market") or "") == market
            ),
            None,
        )
        if target is None:
            continue
        summary_path = Path(str(target.get("summary_path") or ""))
        try:
            summary_path = summary_path.resolve(strict=True)
            if not summary_path.is_relative_to(live_output.resolve()):
                if not is_addition:
                    reasons.append("target_summary_outside_model_scoped_output")
                    break
                try:
                    summary_path = _accepted_model_signal_mirror(target,
                        session_date=str(session.get("session_date") or ""), market=market,
                        live_output=live_output, component=component,
                        accepted=acceptance.get("new_component_acceptance") or {})
                except (FileNotFoundError, ValueError, OSError):
                    reasons.append("target_staged_signal_mirror_unverified")
                    break
                mirrored_count += 1
            summary = _object(summary_path)
        except (FileNotFoundError, json.JSONDecodeError, ValueError, OSError):
            reasons.append("target_summary_unreadable")
            break
        summary_count += 1
        observed_fingerprints.add(str(summary.get("checkpoint_fingerprint") or ""))
    if summary_count != session_count:
        reasons.append("target_signal_session_count_mismatch")
    if observed_fingerprints != {checkpoint_fingerprint}:
        reasons.append("target_checkpoint_fingerprint_mismatch")
    return {
        "matches": not reasons,
        "reasons": sorted(set(reasons)),
        "promotion_receipt": str(live_dir / "promotion_receipt.json"),
        "rebuild_receipt": str(live_dir / "rebuild_receipt.json"),
        "session_count": len(session_dates),
        "minute_rows": int(minute.get("validated_rows") or 0),
        "target_signal_summaries": summary_count,
        "target_signal_mirrors_verified": mirrored_count,
        "target_checkpoint_fingerprints": sorted(observed_fingerprints),
        "replay_entry_contract": replay_entry_contract,
        "required_replay_entry_contract": required_replay_entry_contract,
        "order_price_contract_version": price_contract,
        "required_order_price_contract_version": TW_ORDER_PRICE_CONTRACT_VERSION,
        "promoted_at": promotion.get("promoted_at"),
        "rollback_directory": promotion.get("rollback_directory"),
    }


def _candidate_history_scope(
    args: argparse.Namespace, *, market_config: Any, active_count: int,
    observed: datetime | None = None,
) -> tuple[dict[str, Any], bool]:
    """Distinguish a scheduled current session from a completed replay.

    The forward-only result is diagnostic and never authorizes an addition. A
    prior completed-session receipt and a verified exchange schedule are both
    necessary; neither fabricates an open price, signal, fill, or minute mark.
    """
    start = _requested_start_date(args, observed=observed)
    if observed is not None and (observed.tzinfo is None or observed.utcoffset() is None):
        raise ValueError("candidate observation time must be timezone-aware")
    now = (observed or datetime.now(TAIPEI)).astimezone(TAIPEI)
    public_dir = _resolved(args.tw_public_dir)
    current_only = start == now.date() and args.end_date in {"latest", start.isoformat()}
    requested = {"requested_start_date": args.start_date or start.isoformat(),
                 "requested_end_date": args.end_date}
    if current_only:
        decision = tw_stock_day_decision(
            start, tuple(getattr(market_config, "holidays", ()) or ()),
            parquet_root=public_dir, observed=now,
        )
        if decision.status not in {"actual_open", "scheduled_open"}:
            raise ValueError(f"current session is not confirmed open: {decision.reason}")
        latest, all_sessions, calendar_sha256 = _latest_completed_session(
            tw_public_dir=public_dir, start_date=start - timedelta(days=370),
        )
        if latest < start:
            clock = now.timetz().replace(tzinfo=None)
            phase = ("scheduled_not_started" if clock < time(9, 0) else
                     "in_progress" if clock < time(13, 30) else "waiting_completed_receipt")
            return ({**requested, "scope": "current_session_forward_only",
                     "start_date": start.isoformat(), "end_date": None,
                     "current_session_date": start.isoformat(),
                     "current_session_phase": phase,
                     "current_session_calendar_status": decision.status,
                     "current_session_calendar_reason": decision.reason,
                     "latest_completed_session": latest.isoformat(),
                     "session_count": 0, "official_calendar_sha256": calendar_sha256,
                     "points_per_session_mode": 270,
                     "expected_strategy_minute_rows_after_addition": 0,
                     "expected_rows_after_current_session_completes": (active_count + 1) * 270,
                     "current_session_data_complete": False}, True)
    else:
        latest, all_sessions, calendar_sha256 = _latest_completed_session(
            tw_public_dir=public_dir, start_date=start,
        )
    end = latest if args.end_date == "latest" else date.fromisoformat(args.end_date)
    sessions = [day for day in all_sessions if start <= day <= end]
    if end > latest or not sessions or sessions[0] != start or sessions[-1] != end:
        raise ValueError("candidate start/end must be receipt-verified completed TAIEX sessions")
    return ({**requested, "start_date": start.isoformat(), "end_date": end.isoformat(),
             "latest_completed_session": latest.isoformat(), "session_count": len(sessions),
             "official_calendar_sha256": calendar_sha256, "points_per_session_mode": 270,
             "expected_strategy_minute_rows_after_addition": len(sessions) * (active_count + 1) * 270}, False)


def _forward_candidate_feature_blockers(features: Mapping[str, Any], history: Mapping[str, Any]) -> list[dict[str, str]]:
    """Keep metadata presence distinct from same-session inference proof.

    The bounded feature inspector intentionally does not read every member or
    compare an actual model input to the selected checkpoint. Its ``ready``
    flag is only metadata admission, not permission to start an account.
    """
    if not features.get("required"):
        return []
    blockers: list[dict[str, str]] = []
    paper = features.get("paper_inference")
    if isinstance(paper, Mapping):
        for source_field, history_field, code in (
            ("decision_session", "current_session_date", "factorized_decision_session_mismatch"),
            ("completed_session", "latest_completed_session", "factorized_completed_session_mismatch"),
        ):
            actual, expected = paper.get(source_field), history.get(history_field)
            if not expected or actual != expected:
                blockers.append({"code": code, "detail": f"{source_field}: {actual!r}; expected {expected!r}"})
    if features.get("member_hashes_verified") is not True:
        blockers.append({"code": "factorized_members_not_verified",
                         "detail": "Metadata inspection did not independently read and verify all model-input members."})
    if features.get("checkpoint_input_parity_proven") is not True:
        blockers.append({"code": "checkpoint_input_parity_not_verified",
                         "detail": "The selected checkpoint has not been verified against the actual prepared inference input."})
    return blockers


def _candidate_preflight(
    args: argparse.Namespace, *, market_config: Any,
    market_config_path: Path, experiment_path: Path, experiment: Any,
    requested_artifact: Any, lifecycle: Mapping[str, Any], capital: float,
    accounting_blockers: tuple[Mapping[str, str], ...] = (),
) -> dict[str, Any]:
    """Inspect an unenabled, additive candidate, never an applicable switch.

    Adding an account needs a different cutover mode-set contract from replacing
    one. This receipt does not imply that replacement apply can promote it.
    """
    markets_dir = _resolved(args.markets_dir)
    _specs, _configs, active_markets = _active_specs(markets_dir, live_dir=_resolved(args.live_dir))
    if market_config.enabled or market_config.market in active_markets:
        raise ValueError("candidate preflight requires a disabled independent market")
    live_dir = _resolved(args.live_dir)
    features = inspect_live_feature_source(experiment.data)
    blockers = [*accounting_blockers, *features["blockers"]]
    blockers.append({
        "code": "additive_cutover_not_verified",
        "detail": "This is a disabled candidate preflight, not replacement apply; additive account promotion and retained-history parity are not yet verified.",
    })
    dependencies = []
    physical_field = "day_trade_physical_public_feature_path"
    if getattr(experiment.data, "day_trade_inference_public_feature_path", None):
        # Keep the trained physical path in the checkpoint contract. Inference
        # deliberately resolves a different, source-verified local binding;
        # checking the unused training-host path would reject a valid restored
        # model. Reuse the runner's exact policy instead of duplicating it.
        from train import _day_trade_physical_source_path

        _day_trade_physical_source_path(experiment, mode="infer")
        physical_field = "day_trade_inference_public_feature_path"
    for field, kind in (
        ("parquet_root", "directory"),
        ("factorized_feature_manifest", "file"),
        ("tw_public_feature_path", "file"),
        (physical_field, "file"),
        ("day_trade_minute_execution_root", "directory"),
    ):
        value = str(getattr(experiment.data, field, "") or "")
        if not value:
            continue
        path = _resolved(Path(value))
        exists = path.is_file() if kind == "file" else path.is_dir()
        dependencies.append({"field": field, "path": str(path), "kind": kind, "exists": exists})
        if not exists:
            blockers.append({"code": "source_dependency_missing", "detail": f"{field}: {path}"})
    try:
        flat = {**_flat_live_state(live_dir, set(active_markets)), "ready": True}
    except (RuntimeError, ValueError, OSError) as exc:
        flat = {"path": str(live_dir / "state.json"), "ready": False, "error": str(exc)}
        blockers.append({"code": "live_flat_gate_not_ready", "detail": str(exc)})
    history: dict[str, Any] = {"requested_start_date": args.start_date, "requested_end_date": args.end_date}
    try:
        history, current_only = _candidate_history_scope(
            args, market_config=market_config, active_count=len(active_markets),
        )
        if current_only:
            blockers.extend(_forward_candidate_feature_blockers(features, history))
            blockers.append({
                "code": "forward_only_addition_not_admitted",
                "detail": "A current-session genesis, retained-ledger parity, recovery, and post-close minute acceptance remain unverified; this is not an applicable plan.",
            })
    except (RuntimeError, ValueError, OSError) as exc:
        blockers.append({"code": "official_completed_calendar_not_ready", "detail": str(exc)})
    checkpoint = _resolved(Path(str(market_config.checkpoint_path)))
    return {
        "schema_version": 1, "status": "blocked_preflight", "plan_complete": False,
        "read_only": True, "simulation_only": True, "production_order_possible": False,
        "intent": "add_independent_mode", "mutations": [],
        "candidate": {
            "stable_market_id": market_config.market, "label": market_config.label,
            "enabled": False, "market_config_path": str(market_config_path),
            "experiment_config_path": str(experiment_path),
            "experiment_config_sha256": _sha256(experiment_path),
            "checkpoint_path": str(checkpoint),
            "checkpoint_fingerprint": short_file_fingerprint(checkpoint),
            "requested_artifact": requested_artifact, "fold_id": market_config.fold_id,
            "initial_capital_twd": capital, "lifecycle": dict(lifecycle),
            "live_signal_output_dir": str(_resolved(resolved_live_output_dir(market_config))),
        },
        "active_markets": active_markets,
        "proposed_markets": sorted([*active_markets, market_config.market]),
        "existing_market_config_sha256": {
            market: _sha256(path) for market, path in _market_config_paths(markets_dir).items()
            if market in active_markets
        },
        "preserve_existing_signal_pins": True, "existing_history_parity_proven": False,
        "live_state": flat, "history": history,
        "live_features": features, "source_dependencies": dependencies,
        "paper_accounting": {
            "status": "unsupported" if accounting_blockers else "supported",
            "deployment_admitted": False,
            "blockers": list(accounting_blockers),
        },
        "blockers": blockers,
    }


def _build_plan(args: argparse.Namespace) -> dict[str, Any]:
    market_config_path = _resolved(args.market_config)
    market_config = load_market_config(market_config_path)
    requested_artifact = _require_requested_artifact(
        market_config, getattr(args, "expected_artifact_root", None)
    )
    experiment_path = _resolved(Path(market_config.config_path))
    experiment = load_config(experiment_path)
    if str(experiment.trading.execution_mode) != "tw_day_trade":
        raise ValueError("selected experiment is not execution_mode=tw_day_trade")
    candidate_preflight = bool(getattr(args, "candidate_preflight", False))
    if candidate_preflight and args.action != "plan":
        raise ValueError("candidate preflight is read-only and supports plan only")
    add_mode = bool(getattr(args, "add_mode", False))
    if add_mode and candidate_preflight:
        raise ValueError("independent apply and read-only candidate inspection are distinct operations")
    # A read-only disabled-candidate inspection reports every independently
    # inspectable gate, rather than losing its artifact/source inventory at the
    # first known accounting blocker. Formal plans and ALL writes keep the
    # original early rejection; this diagnostic cannot admit a deployment.
    accounting_blockers: tuple[Mapping[str, str], ...] = ()
    research_capability = None
    try:
        promoted_research = None
        if (add_mode and not candidate_preflight and getattr(market_config, "enabled", False)
                and float(getattr(experiment.trading, "tw_day_trade_short_limit_up_penalty_rate", 0.0)) != 0.0):
            promoted_research = {"live": _resolved(args.live_dir), "market": market_config.market,
                "initial_capital": float(market_config.current_capital or market_config.initial_capital or 0.0),
                "checkpoint": _resolved(Path(market_config.checkpoint_path)), "config": experiment_path}
        _require_supported_paper_accounting(experiment, **(
            {"promoted_research": promoted_research} if promoted_research is not None else {}))
    except ValueError as exc:
        if not str(exc).startswith("unsupported_paper_accounting:"):
            raise
        if candidate_preflight:
            accounting_blockers = ({"code": "unsupported_paper_accounting", "detail": str(exc)},)
        elif (add_mode and getattr(args, "allow_provisional_addition_history", False)
              and (getattr(args, "prepared_addition_component", None)
                   or getattr(args, "resume_addition_candidate", None))
              and getattr(args, "staged_signal_root", None)):
            # This permits staging only when the exact running pinned engine
            # advertises its promotion-receipt gate. Component, cost ABI,
            # retained accounts, source, journal and cutover audits still run.
            research_capability = _native_research_accounting_capability()
        else:
            raise
    if not market_config.day_trade_simulation_enabled or (not candidate_preflight and not add_mode and not market_config.enabled):
        raise ValueError("selected market is not an enabled paper day-trade mode")
    capital = float(
        market_config.current_capital or market_config.initial_capital or 0.0
    )
    if capital != float(args.expected_initial_capital):
        raise ValueError(
            f"initial capital mismatch: resolved={capital} "
            f"expected={args.expected_initial_capital}"
        )

    checkpoint = _resolved(Path(str(market_config.checkpoint_path or "")))
    if not checkpoint.is_file():
        raise FileNotFoundError(checkpoint)
    lifecycle = _fold_lifecycle_evidence(
        market_config=market_config,
        market_config_path=market_config_path,
        checkpoint=checkpoint,
        experiment=experiment,
    )
    if getattr(args, "history_extension", False):
        if candidate_preflight or add_mode:
            raise ValueError("history extension cannot add or replace a strategy")
        require_live_feature_source(experiment.data)
        return _build_history_extension_plan(
            args, market_config=market_config, market_config_path=market_config_path,
            experiment_path=experiment_path, requested_artifact=requested_artifact,
            lifecycle=lifecycle, capital=capital,
        )
    if candidate_preflight:
        return _candidate_preflight(
            args, market_config=market_config, market_config_path=market_config_path,
            experiment_path=experiment_path, experiment=experiment,
            requested_artifact=requested_artifact, lifecycle=lifecycle, capital=capital,
            accounting_blockers=accounting_blockers,
        )
    if add_mode:
        plan = _build_addition_plan(args, market_config, market_config_path, experiment_path,
                                    experiment, requested_artifact, lifecycle, capital)
        if research_capability is not None:
            plan["research_runtime_capability"] = research_capability
            plan["isolated_provisional_research_signals"] = True
        return plan
    # Do not make a training-only wide checkpoint applicable merely by changing
    # its label/enablement or by constructing the six-column executable base.
    require_live_feature_source(experiment.data)
    live_output = _resolved(resolved_live_output_dir(market_config))
    live_dir = _resolved(args.live_dir)
    markets_dir = _resolved(args.markets_dir)
    tw_public_dir = _resolved(args.tw_public_dir)
    start = _requested_start_date(args)
    latest, all_sessions, calendar_sha256 = _latest_completed_session(
        tw_public_dir=tw_public_dir, start_date=start
    )
    requested_end = (
        latest if args.end_date == "latest" else date.fromisoformat(args.end_date)
    )
    if requested_end > latest:
        raise ValueError(
            f"requested end {requested_end} exceeds latest completed session {latest}"
        )
    sessions = [day for day in all_sessions if day <= requested_end]
    if not sessions or sessions[0] != start or sessions[-1] != requested_end:
        raise ValueError(
            "start/end must be receipt-verified TAIEX sessions: "
            f"requested={start}..{requested_end}"
        )

    specs, _configs, active_markets = _active_specs(markets_dir, live_dir=_resolved(args.live_dir))
    if market_config.market not in active_markets:
        raise ValueError(f"replacement market is not active: {market_config.market}")
    flat = _flat_live_state(live_dir, set(active_markets))
    source_ids, source_provenance = _source_ledger_signal_ids(
        live_dir, start_date=start, end_date=requested_end,
        accepted_repair_manifests=tuple(getattr(args, "accepted_repair_manifest", ())),
    )
    expected_keys = {
        (day.isoformat(), market) for day in sessions for market in active_markets
    }
    missing_non_target_keys = sorted(
        key for key in expected_keys - set(source_ids) if key[1] != market_config.market
    )
    repair_markets = {key[1] for key in missing_non_target_keys}
    config_paths = _market_config_paths(markets_dir)
    missing_repair_configs = repair_markets - set(config_paths)
    if missing_repair_configs:
        raise RuntimeError(
            "missing market configs for source-ledger repair: "
            f"{sorted(missing_repair_configs)}"
        )
    _pins, pin_plan = _resolve_source_signal_pins(
        source_ids,
        expected_signal_keys=expected_keys,
        known_markets=set(active_markets),
        allowed_unpinned_markets=repair_markets,
        replacement_signal_markets={market_config.market},
    )
    disk = shutil.disk_usage(live_dir.parent)
    expected_minute_rows = len(sessions) * len(active_markets) * 270
    current_deployment = _current_deployment_evidence(
        live_dir=live_dir,
        market=market_config.market,
        live_output=live_output,
        checkpoint_fingerprint=str(short_file_fingerprint(checkpoint) or ""),
        initial_capital_twd=capital,
        start_date=start,
        end_date=requested_end,
        session_count=len(sessions),
        expected_minute_rows=expected_minute_rows,
    )
    return {
        "schema_version": 1,
        "status": (
            "already_current" if current_deployment["matches"] else "ready_to_apply"
        ),
        "simulation_only": True,
        "production_order_possible": False,
        "replacement": {
            "stable_market_id": market_config.market,
            "label": market_config.label,
            "market_config_path": str(market_config_path),
            "experiment_config_path": str(experiment_path),
            "checkpoint_path": str(checkpoint),
            "checkpoint_fingerprint": short_file_fingerprint(checkpoint),
            "live_signal_output_dir": str(live_output),
            "fold_id": market_config.fold_id,
            "initial_capital_twd": capital,
            "lifecycle": lifecycle,
            "requested_artifact": requested_artifact,
        },
        "history": {
            "start_date": start.isoformat(),
            "end_date": requested_end.isoformat(),
            "latest_completed_session": latest.isoformat(),
            "session_count": len(sessions),
            "points_per_session_mode": 270,
            "expected_strategy_minute_rows": expected_minute_rows,
            "official_calendar_sha256": calendar_sha256,
        },
        "active_markets": active_markets,
        "live_state": flat,
        "source_ledger": {**source_provenance, **pin_plan},
        "source_ledger_repairs": [
            {
                "market": repair_market,
                "market_config_path": str(config_paths[repair_market]),
                "session_dates": [
                    day
                    for day, market in missing_non_target_keys
                    if market == repair_market
                ],
                "reason": "missing_existing_signal_registration_requires_counterfactual_repair",
            }
            for repair_market in sorted(repair_markets)
        ],
        "current_deployment": current_deployment,
        "disk": {
            "filesystem": str(live_dir.parent),
            "free_bytes": disk.free,
        },
    }


def _history_source_streams(live: Path) -> dict[str, Any]:
    """Bind decisions and execution streams, not changing status heartbeats."""
    return {
        name: {"bytes": (live / name).stat().st_size, "sha256": _sha256(live / name)}
        for name in ("events.jsonl", "signals.jsonl", "orders.jsonl", "fills.jsonl",
                     "execution_latency.jsonl") if (live / name).is_file()
    }


def _require_history_source_unchanged(live: Path, proof: Mapping[str, Any]) -> None:
    if _history_source_streams(live) != proof:
        raise RuntimeError("live decisions or execution changed after history-extension planning")


def _prepared_history_evidence(candidate: Path, live: Path, *, sessions: Sequence[date],
                               configs: Mapping[str, Any], manifests: Sequence[Path]) -> dict[str, Any]:
    """An earlier counterfactual prefix may not replace any retained decision."""
    candidate, live = candidate.resolve(strict=True), live.resolve(strict=True)
    if (candidate == live or candidate in live.parents or live in candidate.parents
            or candidate.stat().st_dev != live.stat().st_dev):
        raise ValueError("prepared history requires a separate same-filesystem candidate")
    receipt = _object(candidate / "rebuild_receipt.json")
    if receipt.get("simulation_only") is not True or receipt.get("production_order_possible") is not False:
        raise ValueError("prepared history must be simulation-only with production orders prohibited")
    source = receipt.get("source_signal_ledger") or {}
    if source.get("replacement_signal_markets") or source.get("replaced_pinned_signal_keys"):
        raise ValueError("history extension cannot replace existing signal decisions")
    if (Path(str(source.get("path") or "")).resolve() != live / "events.jsonl"
            or source.get("sha256") != _sha256(live / "events.jsonl")):
        raise ValueError("prepared history does not bind the current live decision journal")
    original, _ = _source_ledger_signal_ids(
        live, start_date=sessions[0], end_date=sessions[-1],
        accepted_repair_manifests=tuple(manifests),
    )
    retained_artifacts = _source_ledger_signal_artifacts(
        live, original, accepted_repair_manifests=tuple(manifests),
    )
    expected = {(day.isoformat(), market) for day in sessions for market in configs}
    if not original or not set(original) <= expected:
        raise ValueError("prepared history has no compatible retained decision scope")
    missing = expected - set(original)
    first_retained = min(day for day, _ in original)
    if not missing or any(day >= first_retained for day, _ in missing):
        raise ValueError("history extension permits only a missing earlier prefix")
    prefix_root = Path(str(receipt.get("missing_signal_root") or "")).resolve(strict=True)
    candidate_modes, live_modes = _object(candidate / "state.json").get("modes") or {}, _object(live / "state.json").get("modes") or {}
    if set(candidate_modes) != set(configs) or set(live_modes) != set(configs):
        raise ValueError("history extension cannot add or remove accounts")
    for market, config in configs.items():
        capital = float(config.current_capital or config.initial_capital or 0)
        if capital <= 0 or any(float(modes[market].get("initial_capital_twd") or 0) != capital
                               for modes in (candidate_modes, live_modes)):
            raise ValueError(f"history extension changed initial capital: {market}")
    seen: dict[tuple[str, str], str] = {}
    artifact_proofs: list[dict[str, Any]] = []
    for session in receipt.get("sessions") or ():
        day = str(session.get("session_date") or "")
        for row in session.get("modes") or ():
            market, signal_id = str(row.get("market") or ""), str(row.get("signal_id") or "")
            key = (day, market)
            if key in seen or key not in expected or not signal_id:
                raise ValueError(f"prepared history has an invalid or duplicate signal: {key}")
            if key in original and signal_id != original[key]:
                raise ValueError(f"prepared history changed a retained signal: {key}")
            paths = {kind: Path(str(row.get(f"{kind}_path") or "")).resolve(strict=True)
                     for kind in ("summary", "weights")}
            for kind, path in paths.items():
                if _sha256(path) != row.get(f"{kind}_sha256"):
                    raise ValueError(f"prepared history signal artifact changed: {key}/{kind}")
                if key in retained_artifacts and row.get(f"{kind}_sha256") != retained_artifacts[key][f"{kind}_sha256"]:
                    raise ValueError(f"prepared history changed retained artifact bytes: {key}/{kind}")
            summary = _object(paths["summary"])
            if summary.get("signal_id") != signal_id:
                raise ValueError(f"prepared history summary identity differs: {key}")
            if key in missing:
                config = configs[market]
                if (not all(path.is_relative_to(prefix_root / market) for path in paths.values())
                        or summary.get("counterfactual_signal_regeneration") is not True
                        or summary.get("simulation_only") is not True
                        or summary.get("production_order_possible") is not False
                        or summary.get("checkpoint_fingerprint") != short_file_fingerprint(
                            _resolved(Path(config.checkpoint_path)))
                        or str(summary.get("replay_effective_signal_at") or "")[:10] != day):
                    raise ValueError(f"missing-prefix signal is not the selected marked counterfactual: {key}")
            seen[key] = signal_id
            artifact_proofs.append({"session_date": day, "market": market, "signal_id": signal_id,
                                    **{f"{kind}_{field}": str(paths[kind]) if field == "path"
                                       else row[f"{kind}_sha256"]
                                       for kind in paths for field in ("path", "sha256")}})
    if set(seen) != expected:
        raise ValueError("prepared history does not cover every official session and configured mode")
    return {"candidate_dir": str(candidate), "rebuild_receipt_sha256": _sha256(candidate / "rebuild_receipt.json"),
            "retained_decision_count": len(original), "retained_artifact_pin_count": len(retained_artifacts),
            "counterfactual_prefix_count": len(missing),
            "prefix_last_session": max(day for day, _ in missing),
            "source_streams": _history_source_streams(live), "signal_artifacts": artifact_proofs}


def _build_history_extension_plan(args, *, market_config, market_config_path,
                                  experiment_path, requested_artifact, lifecycle, capital):
    live = _resolved(args.live_dir)
    specs, configs, markets = _active_specs(_resolved(args.markets_dir), live_dir=live)
    expected = set(markets)
    if market_config.market not in expected:
        raise ValueError("history verification target is not a configured mode")
    flat = _flat_live_state(live, expected)
    start = _requested_start_date(args)
    latest, calendar, digest = _latest_completed_session(tw_public_dir=_resolved(args.tw_public_dir), start_date=start)
    end = latest if args.end_date == "latest" else date.fromisoformat(args.end_date)
    sessions = [day for day in calendar if day <= end]
    if not sessions or sessions[0] != start or sessions[-1] != end or end > latest:
        raise ValueError("history extension requires the exact receipt-verified completed session range")
    target = {"stable_market_id": market_config.market, "label": market_config.label,
              "market_config_path": str(market_config_path), "experiment_config_path": str(experiment_path),
              "checkpoint_path": str(_resolved(Path(market_config.checkpoint_path))),
              "checkpoint_fingerprint": short_file_fingerprint(_resolved(Path(market_config.checkpoint_path))),
              "live_signal_output_dir": str(_resolved(resolved_live_output_dir(market_config))),
              "fold_id": market_config.fold_id, "initial_capital_twd": capital,
              "lifecycle": lifecycle, "requested_artifact": requested_artifact}
    history = {"start_date": str(start), "end_date": str(end), "latest_completed_session": str(latest),
               "session_count": len(sessions), "points_per_session_mode": 270,
               "expected_strategy_minute_rows": len(sessions) * len(expected) * 270,
               "official_calendar_sha256": digest}
    status_path = _resolved(args.operations_root) / market_config.market / "status.json"
    if args.action == "verify" or (live / "promotion_receipt.json").is_file() and status_path.is_file():
        previous = _object(status_path) if status_path.is_file() else {}
        prior = previous.get("plan") or {}
        promotion = _object(live / "promotion_receipt.json") if (live / "promotion_receipt.json").is_file() else {}
        prepared = prior.get("prepared_history") or {}
        matches = (prior.get("operation") == "extend_history" and prior.get("replacement") == target
                   and prior.get("history") == history and set(prior.get("active_markets") or ()) == expected
                   and (promotion.get("acceptance") or {}).get("rebuild_receipt_sha256") == prepared.get("rebuild_receipt_sha256")
                   and prepared.get("rebuild_receipt_sha256") == _sha256(live / "rebuild_receipt.json"))
        if matches:
            _require_history_source_unchanged(Path(str(promotion["rollback_directory"])), prepared["source_streams"])
            for proof in prepared["signal_artifacts"]:
                for kind in ("summary", "weights"):
                    if _sha256(Path(proof[f"{kind}_path"])) != proof[f"{kind}_sha256"]:
                        raise RuntimeError("promoted history signal artifacts changed")
            return {**prior, "status": "already_current", "current_deployment": {
                "matches": True, "reasons": [], "promotion_receipt": str(live / "promotion_receipt.json"),
                "rollback_directory": promotion.get("rollback_directory")}}
        if args.action == "verify":
            raise RuntimeError("current history is not the exact accepted history-extension operation")
    if args.prepared_candidate is None:
        raise ValueError("history extension plan/apply requires --prepared-candidate")
    proof = _prepared_history_evidence(_resolved(args.prepared_candidate), live, sessions=sessions,
                                      configs={spec.market: configs[spec.market] for spec in specs},
                                      manifests=tuple(args.accepted_repair_manifest))
    return {"schema_version": 1, "operation": "extend_history", "plan_complete": True,
            "status": "ready_to_apply", "simulation_only": True, "production_order_possible": False,
            "replacement": target, "history": history, "active_markets": markets,
            "live_state": flat, "prepared_history": proof, "source_ledger_repairs": [],
            "current_deployment": {"matches": False, "reasons": ["history_extension_not_promoted"]},
            "disk": {"filesystem": str(live.parent), "free_bytes": shutil.disk_usage(live.parent).free}}


def _retained_minute_endpoint_preflight(
    live: Path, *, sessions: Sequence[date], markets: set[str],
) -> dict[str, Any]:
    """Find impossible missing endpoints before copying an additive ledger.

    This is only a necessary condition: it does not validate interior marks,
    their provenance, or the current data and execution readiness. The full
    isolated candidate must still pass the unmodified promotion validator.
    """
    from scripts.rebuild_tw_day_trade_minute_curves import missing_accepted_endpoints
    from stockagent.live.paper_journal import layout_generations, open_paper_journal

    if (not sessions or list(sessions) != sorted(set(sessions)) or not markets
            or any(not isinstance(market, str) or not market.strip() for market in markets)):
        raise ValueError("retained endpoint preflight needs ordered unique sessions and active markets")
    path = live / "marks.jsonl"
    before = path.stat()
    before_heads = layout_generations(live, names=("marks.jsonl",))
    with open_paper_journal(path, "r", encoding="utf-8") as stream:
        rows = (json.loads(line) for line in stream if line.strip())
        missing = missing_accepted_endpoints(
            rows, start=sessions[0], end=sessions[-1],
            expected_sessions=[day.isoformat() for day in sessions],
            expected_markets=markets,
        )
    after = path.stat()
    after_heads = layout_generations(live, names=("marks.jsonl",))
    identity = lambda value: (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns)
    if identity(before) != identity(after) or before_heads != after_heads:
        raise RuntimeError("retained minute journal changed during endpoint preflight; retry")
    return {
        "contract": "retained_completed_session_endpoint_preflight_v1",
        "status": "blocked" if missing else "passed_necessary_condition_only",
        "session_count": len(sessions), "retained_market_count": len(markets),
        "marks_file_size_bytes": before.st_size,
        "missing_session_markets": missing,
        "full_minute_grid_or_source_validation_claimed": False,
    }


def _build_addition_plan(args, config, config_path, experiment_path, experiment,
                         requested_artifact, lifecycle, capital):
    markets_dir = _resolved(args.markets_dir)
    if config_path.resolve().parent != markets_dir or _market_config_paths(markets_dir).get(config.market) != config_path:
        raise ValueError("addition config must be staged inside the active markets directory before formal planning")
    require_live_feature_source(experiment.data)
    start = _requested_start_date(args)
    latest, calendar, digest = _latest_completed_session(
        tw_public_dir=_resolved(args.tw_public_dir), start_date=start)
    end = latest if args.end_date == "latest" else date.fromisoformat(args.end_date)
    sessions = [d for d in calendar if d <= end]
    if not sessions or sessions[0] != start or sessions[-1] != end or end > latest:
        raise ValueError("addition requires the exact receipt-verified completed session range")
    _, _, active = _active_specs(_resolved(args.markets_dir), live_dir=_resolved(args.live_dir))
    expected = set(active) | {config.market}
    live = _resolved(args.live_dir)
    current = _current_deployment_evidence(
        live_dir=live, market=config.market, live_output=_resolved(resolved_live_output_dir(config)),
        checkpoint_fingerprint=str(short_file_fingerprint(_resolved(Path(config.checkpoint_path)))),
        initial_capital_twd=capital, start_date=start, end_date=end, session_count=len(sessions),
        expected_minute_rows=len(sessions)*len(expected)*270,
        required_replay_entry_contract=(REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL
            if getattr(args, "historical_full_fill_0901", False)
            else REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE))
    if config.market in active and not current["matches"]:
        raise ValueError("addition cannot replace an already active market")
    resumed = getattr(args, "resume_addition_candidate", None)
    if resumed and config.market in (_object(live / "state.json").get("modes") or {}) and config.market not in active:
        from stockagent.live.day_trade_addition import inspect_aborted_activation
        abort = inspect_aborted_activation(live, _resolved(resumed))
        if abort["added_market"] != config.market or set(abort["retained_markets"]) != set(active):
            raise ValueError("resumed additive candidate has a different market scope")
        flat = {"path": str(live / "state.json"), "flat_markets": sorted(active),
                "aborted_unfunded_activation": config.market,
                "recovery_requires_preserved_activation_evidence": True}
    else:
        flat = _flat_live_state(live, set(active))
    # A fresh union copies the live retained marks. The later curve builder
    # cannot recreate a missing accepted endpoint, so detect it before copying
    # potentially many GiB. A resumed candidate can contain separate verified
    # repair evidence and is still checked by the full candidate validator.
    endpoint_preflight = None
    if not current["matches"] and not resumed:
        endpoint_preflight = _retained_minute_endpoint_preflight(
            live, sessions=sessions, markets=set(active))
        if getattr(args, "recover_retained_verified_flat_gaps", False):
            from stockagent.live.day_trade_addition import inspect_retained_flat_gap_projection
            _, _, projection = inspect_retained_flat_gap_projection(live,
                sessions=[day.isoformat() for day in sessions], markets=set(active),
                reconstructed_at=datetime.now(TAIPEI))
            endpoint_preflight["verified_flat_gap_repair"] = projection
            endpoint_preflight["status"] = "verified_scoped_flat_valuation_recovery_not_applied"
        elif (endpoint_preflight["status"] == "blocked"
                and getattr(args, "recover_retained_cash_curve_gaps", False)):
            from stockagent.live.day_trade_addition import inspect_retained_curve_recovery
            proof, _rows = inspect_retained_curve_recovery(live,
                sessions=[day.isoformat() for day in sessions], markets=set(active))
            endpoint_preflight["cash_and_opening_recovery"] = proof
            endpoint_preflight["status"] = "verified_cash_valuation_recovery_not_applied"
    endpoint_blocked = bool(endpoint_preflight and endpoint_preflight["status"] == "blocked")
    cost_targets = []
    for value in getattr(args, "provisional_opening_cost_valuation", ()):
        try:
            mode, day, symbol = value.rsplit(":", 2)
            if (mode not in active or day not in {d.isoformat() for d in sessions}
                    or not symbol.strip() or value in cost_targets):
                raise ValueError
        except (AttributeError, ValueError) as exc:
            raise ValueError("retained cost valuation requires a unique existing MARKET:SESSION:SYMBOL") from exc
        cost_targets.append(value)
    first_bar_targets = []
    for value in getattr(args, "provisional_opening_first_bar_valuation", ()):
        try:
            mode, day, symbol = value.rsplit(":", 2)
            if (mode not in active or day not in {d.isoformat() for d in sessions}
                    or not symbol.strip() or value in first_bar_targets):
                raise ValueError
        except (AttributeError, ValueError) as exc:
            raise ValueError("retained first-bar valuation requires a unique existing MARKET:SESSION:SYMBOL") from exc
        first_bar_targets.append(value)
    if first_bar_targets and cost_targets:
        raise ValueError("choose first-bar or cost opening assumption, not both")
    return {"schema_version": 1, "operation": "add_independent_mode",
            "plan_complete": not endpoint_blocked,
            "status": ("already_current" if current["matches"] else
                       "blocked_retained_minute_endpoints" if endpoint_blocked else "ready_to_apply"),
            "simulation_only": True, "production_order_possible": False,
            "provisional_retained_opening_cost_valuation": sorted(cost_targets),
            "provisional_retained_opening_first_bar_valuation": sorted(first_bar_targets),
            "replacement": {"stable_market_id": config.market, "label": config.label,
                "market_config_path": str(config_path), "experiment_config_path": str(experiment_path),
                "checkpoint_path": str(_resolved(Path(config.checkpoint_path))),
                "checkpoint_fingerprint": short_file_fingerprint(_resolved(Path(config.checkpoint_path))),
                "live_signal_output_dir": str(_resolved(resolved_live_output_dir(config))),
                "fold_id": config.fold_id, "initial_capital_twd": capital,
                "lifecycle": lifecycle, "requested_artifact": requested_artifact},
            "active_markets": sorted(expected), "retained_markets": sorted(set(active)-{config.market}),
            "live_state": flat, "current_deployment": current,
            "history": {"start_date": str(start), "end_date": str(end),
                "latest_completed_session": str(latest), "session_count": len(sessions),
                "points_per_session_mode": 270, "expected_strategy_minute_rows": len(sessions)*len(expected)*270,
                "official_calendar_sha256": digest,
                **({"replay_entry_contract": REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL,
                    "historical_entry_time": "09:01:00 Asia/Taipei",
                    "liquidity_assumption": "full_legal_NAV_funded_target_no_liquidity_claim"}
                   if getattr(args, "historical_full_fill_0901", False) else {})},
            "retained_minute_endpoint_preflight": endpoint_preflight,
            "source_ledger": {"policy": "retain_existing_decision_and_execution_bytes_and_account_states"},
            "source_ledger_repairs": []}


def _verify_generated_signals(
    plan: Mapping[str, Any], sessions: Sequence[date], markets_dir: Path
) -> dict[str, Any]:
    replacement = plan["replacement"]
    market_config = load_market_config(Path(str(replacement["market_config_path"])))
    if plan.get("operation") == "add_independent_mode":
        if plan.get("isolated_provisional_research_signals") is True:
            specs, _configs, errors = _mode_specs(markets_dir, include_disabled=True,
                isolated_provisional_research_replay=True,
                preflight_market_config=Path(str(replacement["market_config_path"])))
        else:
            specs, _configs, errors = _mode_specs(markets_dir, include_disabled=True,
                promoted_research_state_dir=_resolved(Path(str(
                    (plan.get("live_state") or {}).get("path", DEFAULT_LIVE_DIR)))))
        if errors:
            raise RuntimeError(f"candidate mode configuration errors: {errors}")
    else:
        specs, _configs, _markets = _active_specs(markets_dir)
    spec = next(
        item for item in specs if item.market == replacement["stable_market_id"]
    )
    if plan.get("verification_signal_dir"):
        spec = replace(spec, live_output_dir=Path(plan["verification_signal_dir"]))
    expected_fingerprint = str(replacement["checkpoint_fingerprint"] or "")
    fingerprints: set[str] = set()
    signal_ids: set[str] = set()
    verified_artifacts: list[dict[str, str]] = []
    for day in sessions:
        _generated_at, summary_path, weights_path, summary, _rows = (
            _latest_valid_signal(spec, day)
        )
        if not bool(summary.get("counterfactual_signal_regeneration")):
            raise RuntimeError(f"{day}: replacement signal is not counterfactual")
        fingerprint = str(summary.get("checkpoint_fingerprint") or "")
        if fingerprint != expected_fingerprint:
            raise RuntimeError(
                f"{day}: checkpoint fingerprint {fingerprint!r} != "
                f"{expected_fingerprint!r}"
            )
        fingerprints.add(fingerprint)
        signal_ids.add(str(summary.get("signal_id") or ""))
        verified_artifacts.append({"session_date": day.isoformat(),
            "signal_id": str(summary.get("signal_id") or ""),
            "summary_sha256": _sha256(summary_path), "weights_sha256": _sha256(weights_path)})
    if len(signal_ids) != len(sessions):
        raise RuntimeError("replacement history does not have one signal per session")
    return {
        "market": market_config.market,
        "sessions": len(sessions),
        "checkpoint_fingerprints": sorted(fingerprints),
        "distinct_signal_ids": len(signal_ids),
        "verified_artifacts": verified_artifacts,
    }


def _verify_prepared_addition_component(
    component: Path, *, market: str, checkpoint_fingerprint: str, initial_capital: float,
    sessions: Sequence[date], verified_signals: Sequence[Mapping[str, Any]],
    allow_provisional_research: bool,
) -> dict[str, Any]:
    """Admit an already built independent component without changing a ledger."""
    from scripts.promote_tw_day_trade_replay import _validate_rebuild

    receipt_path, state_path = component / "rebuild_receipt.json", component / "state.json"
    receipt_hash, state_hash = _sha256(receipt_path), _sha256(state_path)
    receipt, state = _object(receipt_path), _object(state_path)
    modes = state.get("modes") or {}
    mode = modes.get(market) or {}
    expected_days = [day.isoformat() for day in sessions]
    if (set(modes) != {market} or mode.get("checkpoint_fingerprint") != checkpoint_fingerprint
            or float(mode.get("initial_capital_twd") or 0) != float(initial_capital)):
        raise ValueError("prepared addition market, checkpoint or capital differs")
    rows = receipt.get("sessions")
    if not isinstance(rows, list) or [row.get("session_date") for row in rows] != expected_days:
        raise ValueError("prepared addition sessions differ from the requested trading calendar")
    artifacts = {}
    for signal in verified_signals:
        day = str(signal.get("session_date") or "")
        if not day or day in artifacts:
            raise ValueError("verified staged signal sessions are missing or duplicated")
        artifacts[day] = signal
    if set(artifacts) != set(expected_days):
        raise ValueError("verified staged signal session set differs from prepared addition")
    for row in rows:
        day = row["session_date"]
        mode_rows = row.get("modes") or []
        if len(mode_rows) != 1 or mode_rows[0].get("market") != market:
            raise ValueError("prepared addition contains another market")
        if any(mode_rows[0].get(field) != artifacts[day].get(field)
               for field in ("signal_id", "summary_sha256", "weights_sha256")):
            raise ValueError(f"{day}: prepared replay and staged signal lineage differ")
    acceptance = _validate_rebuild(component, expected_markets={market},
        allow_provisional_research_market=market if allow_provisional_research else None)
    if acceptance.get("session_dates") != expected_days:
        raise ValueError("prepared addition independent acceptance has a different session set")
    if allow_provisional_research and (acceptance.get("provisional_research") or {}).get("market") != market:
        raise ValueError("prepared provisional addition lacks its accepted market disclosure")
    if _sha256(receipt_path) != receipt_hash or _sha256(state_path) != state_hash:
        raise RuntimeError("prepared addition changed during verification")
    return {"market": market, "session_count": len(expected_days),
            "rebuild_receipt_sha256": receipt_hash, "state_sha256": state_hash,
            "provisional_research": acceptance.get("provisional_research")}


def _has_provisional_addition_history(acceptance: Mapping[str, Any]) -> bool:
    component = acceptance.get("new_component_acceptance") or {}
    disclosure = component.get("provisional_research") if isinstance(component, Mapping) else None
    return isinstance(disclosure, Mapping) and disclosure.get("source_gaps_may_change_results") is True


def _verify_repaired_signals(
    repairs: Sequence[Mapping[str, Any]], markets_dir: Path
) -> list[dict[str, Any]]:
    specs, _configs, _markets = _active_specs(markets_dir)
    specs_by_market = {spec.market: spec for spec in specs}
    accepted: list[dict[str, Any]] = []
    for repair in repairs:
        market = str(repair["market"])
        spec = specs_by_market[market]
        signal_ids: list[str] = []
        for raw_day in repair["session_dates"]:
            day = date.fromisoformat(str(raw_day))
            _generated_at, _summary_path, _weights_path, summary, _rows = (
                _latest_valid_signal(spec, day)
            )
            if not bool(summary.get("counterfactual_signal_regeneration")):
                raise RuntimeError(
                    f"{day}/{market}: repaired signal is not counterfactual"
                )
            signal_ids.append(str(summary.get("signal_id") or ""))
        accepted.append(
            {
                "market": market,
                "session_dates": list(repair["session_dates"]),
                "distinct_signal_ids": len(set(signal_ids)),
            }
        )
    return accepted


def _wait_engine_sync(
    live_dir: Path, expected_markets: set[str], *, timeout_seconds: float = 90.0
) -> dict[str, Any]:
    deadline = wall_time.monotonic() + timeout_seconds
    while wall_time.monotonic() < deadline:
        try:
            sync = _object(live_dir / "service_sync.json")
            _require_fresh_receipt(sync, "heartbeat_at" if "heartbeat_at" in sync else "published_at", datetime.now(TAIPEI))
        except (FileNotFoundError, json.JSONDecodeError, ValueError):
            wall_time.sleep(1.0)
            continue
        except OSError:
            # The stable reader rejects a receipt replaced during a read.
            # Retry within this deadline; do not weaken the generation fence.
            wall_time.sleep(0.05)
            continue
        if (
            set(sync.get("enabled_markets") or ()) == expected_markets
            and int(sync.get("mode_count") or 0) == len(expected_markets)
            and bool(sync.get("ledger_integrity_ready"))
        ):
            return sync
        wall_time.sleep(1.0)
    raise RuntimeError("paper engine did not acknowledge the promoted ledger")


def _wait_discord_ready(
    *,
    expected_engine_run_id: str,
    expected_markets: set[str],
    target_market: str,
    checkpoint_fingerprint: str,
    previous_run_id: str,
    timeout_seconds: float = 240.0,
) -> dict[str, Any]:
    status_path = _resolved(DISCORD_STATUS_PATH)
    deadline = wall_time.monotonic() + timeout_seconds
    while wall_time.monotonic() < deadline:
        try:
            status = _object(status_path)
            _require_fresh_receipt(status, "updated_at", datetime.now(TAIPEI))
        except (FileNotFoundError, json.JSONDecodeError, ValueError):
            wall_time.sleep(1.0)
            continue
        except OSError:
            wall_time.sleep(0.05)
            continue
        warmup = status.get("startup_inference_warmup") or {}
        warm_markets = {
            str(row.get("market") or ""): row
            for row in warmup.get("markets") or ()
            if isinstance(row, Mapping)
        }
        target_warm = warm_markets.get(target_market) or {}
        current_run = str(status.get("run_id") or "")
        if (
            current_run
            and current_run != previous_run_id
            and bool(status.get("discord_connected"))
            and str(status.get("core_health") or "") == "ready"
            and set(status.get("scheduled_day_trade_markets") or ()) == expected_markets
            and str(status.get("engine_run_id") or "") == expected_engine_run_id
            and str(warmup.get("status") or "") == "ready"
            and int(warmup.get("ready_count") or 0) == len(expected_markets)
            and str(warmup.get("run_id") or "") == current_run
            and set(warm_markets) == expected_markets
            and len(warmup.get("markets") or ()) == len(expected_markets)
            and all(row.get("status") == "ready" for row in warm_markets.values())
            and str(target_warm.get("checkpoint_fingerprint") or "")
            == checkpoint_fingerprint
        ):
            return status
        wall_time.sleep(1.0)
    raise RuntimeError("Discord did not acknowledge the promoted ledger and checkpoint")


def _verify_dashboard(
    *,
    market: str,
    start_date: str,
    end_date: str,
    expected_markets: set[str],
) -> dict[str, Any]:
    query = urllib.parse.urlencode(
        {"range": "all", "start_date": start_date, "end_date": end_date}
    )
    ui_query = urllib.parse.urlencode({"range": "all", "resolution": "1m", "encoding": "v2",
                                     "start_date": start_date, "end_date": end_date})
    results: dict[str, Any] = {}
    for name, url in {
        "local": f"http://127.0.0.1:8766/api/history?{query}",
        "public_gateway": f"http://127.0.0.1:8770/tw-day-trade/api/history?{query}",
        "public_ui_minute_history": f"http://127.0.0.1:8770/tw-day-trade/api/history?{ui_query}",
    }.items():
        payload = _json_get(url)
        if name == "public_ui_minute_history" and payload.get("history_encoding") != "minute_columns_v2":
            raise RuntimeError("public UI minute history did not return its encoded contract")
        dates = _visible_history_dates(payload, market)
        if not dates or dates[0] != start_date or dates[-1] != end_date:
            raise RuntimeError(
                f"{name} history range mismatch for {market}: "
                f"{dates[:1]}..{dates[-1:] if dates else []}"
            )
        results[name] = {
            "http_status": 200,
            "first_session_date": dates[0],
            "last_session_date": dates[-1],
            "session_count": len(dates),
        }
    signals = _json_get(
        "http://127.0.0.1:8770/tw-day-trade/api/signals?"
        + urllib.parse.urlencode(
            {"mode": market, "date": start_date, "offset": 0, "limit": 1}
        )
    )
    if int(signals.get("total") or 0) <= 0:
        raise RuntimeError("public dashboard exposes no replacement signal detail")
    results["public_signal_detail"] = {
        "http_status": 200,
        "session_date": start_date,
        "total": int(signals.get("total") or 0),
    }
    for name, url in {
        "local_status": "http://127.0.0.1:8766/api/status",
        "public_gateway_status": "http://127.0.0.1:8770/tw-day-trade/api/status",
    }.items():
        payload = _json_get(url)
        service_sync = payload.get("service_sync") or {}
        ledger = payload.get("ledger_integrity") or {}
        if (
            service_sync.get("synchronized") is not True
            or int(service_sync.get("revision_lag") or 0) != 0
            or set(service_sync.get("enabled_markets") or ()) != expected_markets
            or ledger.get("ready") is not True
            or int(ledger.get("divergence_count") or 0) != 0
        ):
            raise RuntimeError(f"{name} runtime synchronization is not accepted")
        results[name] = {
            "http_status": 200,
            "health": payload.get("health"),
            "operational_issues": payload.get("operational_issues") or [],
            "synchronized": True,
            "revision_lag": 0,
            "ledger_integrity_ready": True,
            "ledger_divergence_count": 0,
        }
    for name, endpoint, scope in (
        ("public_live_snapshot", "live-snapshot", "committed_open_positions_only"),
        ("public_live_events", "live-events", "recent_committed_events_only"),
    ):
        payload = _json_get(f"http://127.0.0.1:8770/tw-day-trade/api/{endpoint}")
        rows = payload.get("rows")
        try:
            stamp = datetime.fromisoformat(str(payload.get("as_of") or "").replace("Z", "+00:00"))
            clock_valid = stamp.utcoffset() is not None
        except (ValueError, TypeError):
            clock_valid = False
        if (payload.get("schema_version") != 1 or payload.get("simulation_only") is not True
                or payload.get("production_order_possible") is not False or payload.get("scope") != scope
                or type(payload.get("state_revision")) is not int or payload["state_revision"] <= 0
                or not clock_valid or not isinstance(rows, list)
                or any(not isinstance(row, Mapping) or row.get("market") not in expected_markets for row in rows)):
            raise RuntimeError(f"{name} committed panel contract is not accepted")
        if name == "public_live_snapshot":
            modes = payload.get("modes")
            if (not isinstance(modes, list) or any(not isinstance(row, Mapping) for row in modes)
                    or {row.get("market") for row in modes} != expected_markets or len(modes) != len(expected_markets)
                    or any(type(row.get("open_position_count")) is not int or row["open_position_count"] < 0 for row in modes)
                    or any(sum(row.get("market") == mode["market"] for row in rows) != mode["open_position_count"] for mode in modes)):
                raise RuntimeError("public_live_snapshot mode and position counts differ")
        results[name] = {"http_status": 200, "scope": scope,
                         "state_revision": payload["state_revision"], "returned_rows": len(rows)}
    return results


def _promote_with_cutover(command, *, before_exchange, stage, run_dir):
    """Use the canonical promoter's late-drain hook, retaining ordinary logs."""
    from scripts import promote_tw_day_trade_replay as promoter
    stdout_path, stderr_path = run_dir / f"{stage}.stdout.log", run_dir / f"{stage}.stderr.log"
    started = datetime.now(TAIPEI)
    with stdout_path.open("w", encoding="utf-8") as stdout, stderr_path.open("w", encoding="utf-8") as stderr:
        with redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                promoter.main(argv=list(command[2:]), before_exchange=before_exchange)
            except Exception as exc:
                print(f"{type(exc).__name__}: {exc}", file=stderr)
                raise
    return {"stage": stage, "command": list(command), "returncode": 0,
            "started_at": started.isoformat(), "completed_at": datetime.now(TAIPEI).isoformat(),
            "stdout_path": str(stdout_path), "stderr_path": str(stderr_path),
            "writer_drain": "canonical_after_full_source_validation"}


def _discord_environment_bound_path(path: Path) -> Path:
    """Locate the bound before-image, never use this alias for replacement.

    A bind-mounted file pins its old inode. Atomic replacement inside the
    read-only code parent is impossible; resolving /proc/1/root would also jump
    back into that overlay. Use the same un-resolved manager alias as the
    canonical live-input binding, and reject a stale or redirected input.
    """
    from stockagent.live.service_code_release import ENVIRONMENT, mount_bindings

    release = os.environ.get(ENVIRONMENT)
    if not release or path != REPO_ROOT / "services/discord_bot/.env":
        return path
    matches = [source for source, target, readonly in mount_bindings(Path(release), REPO_ROOT)
               if target == path and readonly]
    if len(matches) != 1:
        raise RuntimeError("Discord environment has no unique canonical live-input binding")
    native = matches[0]
    original, bound = native.lstat(), path.stat()
    if (not stat.S_ISREG(original.st_mode)
            or (original.st_dev, original.st_ino) != (bound.st_dev, bound.st_ino)):
        raise RuntimeError("Discord environment no longer matches its bound native input")
    return native


def _native_engine_env_input_current() -> bool:
    """Compare actual manager/engine mount namespaces without reading secrets."""
    from stockagent.live.service_code_release import (
        configured_release, control_live_env, native_owner_pid,
    )
    if configured_release(REPO_ROOT, role="engine") is None:
        return True
    pid = native_owner_pid(REPO_ROOT, role="engine")
    manager = control_live_env(REPO_ROOT)
    engine = control_live_env(REPO_ROOT, namespace_pid=pid)
    if native_owner_pid(REPO_ROOT, role="engine") != pid:
        raise RuntimeError("native engine changed during environment binding inspection")
    return manager["signature"][:2] == engine["signature"][:2]


def _ensure_discord_deployment_schedule(market: str, *, run_dir: Path, env_path: Path | None = None,
                                        request_warmup: bool = True):
    """Extend only the selected allow-list; keep other schedules and secrets exact."""
    logical_path = env_path or _resolved(Path(os.environ.get("STOCKAGENT_DISCORD_ENV_FILE") or "services/discord_bot/.env"))
    path = _discord_environment_bound_path(logical_path)
    info = path.stat()
    signature = [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_nlink]
    before = path.read_bytes()
    lines = before.decode().splitlines(keepends=True)
    key = "STOCKAGENT_SCHEDULED_MARKETS"
    indices = [i for i, line in enumerate(lines) if line.strip().removeprefix("export ").startswith(key+"=")]
    if len(indices) > 1:
        raise ValueError("ambiguous duplicate Discord schedule key")
    previous = None
    if indices:
        i = indices[0]
        previous = lines[i]
        value = shlex.split(lines[i].strip().removeprefix("export ").split("=", 1)[1], comments=True)
        if len(value) != 1:
            raise ValueError("Discord schedule is not a literal market allow-list")
        markets = [item.strip() for item in value[0].split(",") if item.strip()]
        if not any(item.casefold() in {"all", "*"} for item in markets) and market not in markets:
            markets.append(market)
            lines[i] = key+"="+",".join(markets)+"\n"
    schedule_changed = "".join(lines).encode() != before
    deadline_key = "STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL"
    observed = datetime.now(TAIPEI)
    deadline = None
    deadline_indices = [i for i, line in enumerate(lines) if line.strip().removeprefix("export ").startswith(deadline_key+"=")]
    if len(deadline_indices) > 1:
        raise ValueError("ambiguous duplicate deployment warmup deadline")
    if deadline_indices:
        values = shlex.split(lines[deadline_indices[0]].strip().removeprefix("export ").split("=", 1)[1], comments=True)
        if len(values) != 1:
            raise ValueError("deployment warmup deadline is not a literal timestamp")
        at = datetime.fromisoformat(values[0])
        if at.tzinfo is None or at.utcoffset() is None:
            raise ValueError("deployment warmup deadline requires a timezone")
        deadline = values[0]
    if request_warmup or schedule_changed:
        reusable = (deadline is not None and not schedule_changed
                    and observed < at <= observed + timedelta(minutes=10))
        if not reusable:
            deadline = (observed+timedelta(minutes=10)).isoformat(timespec="seconds")
            deadline_line = deadline_key+"="+deadline+"\n"
            if deadline_indices:
                lines[deadline_indices[0]] = deadline_line
            else:
                if lines and not lines[-1].endswith("\n"):
                    lines[-1] += "\n"
                lines.append(deadline_line)
    if path.read_bytes() != before:
        raise RuntimeError("Discord environment changed while planning the scoped update")
    rendered = "".join(lines)
    changed = rendered.encode() != before
    write_proof = None
    if changed:
        if path != logical_path:
            from stockagent.live.service_code_release import control_live_env
            write_proof = control_live_env(REPO_ROOT, action="replace", text=rendered,
                expected_bytes=before, expected_signature=signature)
        else:
            atomic_write_text(path, rendered, durable=True, mode=0o600)
    receipt = {"contract": "additive_schedule_and_bounded_no_publication_warmup_v1",
               "market": market, "env_path": str(logical_path), "previous_schedule_line": previous,
               "write_path_contract": ("canonical_manager_namespace_env_replace_v1" if path != logical_path
                                       else "explicit_environment_path_v1"),
               "environment_changed": changed,
               "environment_write_receipt": write_proof,
               "warmup_deadline": deadline, "other_environment_values_unchanged": True,
               "simulation_only": True, "production_order_possible": False}
    _atomic_json(run_dir / "discord_schedule_update.json", receipt)
    return receipt


def _addition_replay_flags(args, *, market: str, live: Path) -> list[str]:
    """An explicit retrospective scenario, never a live execution setting."""
    if not getattr(args, "historical_full_fill_0901", False):
        return []
    return ["--historical-full-fill-0901", "--source-ledger-dir", str(live),
            "--allow-unpinned-market", market]


def _addition_tree_logical_bytes(root: Path) -> int:
    """Count every copied name, rejecting redirects and unmeasured members."""
    root = Path(root).resolve(strict=True)
    root_device = root.stat().st_dev
    total = 0
    for directory, names, files in os.walk(root, followlinks=False):
        parent = Path(directory)
        for name in (*names, *files):
            item = parent / name
            info = item.lstat()
            if stat.S_ISLNK(info.st_mode):
                raise ValueError(f"prepared addition refuses a symlink: {item}")
            if info.st_dev != root_device:
                raise ValueError("prepared addition inventory crosses a filesystem")
            if stat.S_ISREG(info.st_mode):
                total += info.st_size
            elif not stat.S_ISDIR(info.st_mode):
                raise ValueError(f"prepared addition refuses an unmeasured member: {item}")
    return total


@contextmanager
def _prepared_addition_capacity_lease(*, live: Path, component: Path, signals: Path,
                                      operations: Path, accepted_signals: Path, market: str,
                                    resume_candidate: Path | None = None, scoped_flat_curves: bool = False):
    """Reserve actual clone growth on the live filesystem and its WSL backing."""
    from stockagent.data_sync.cache_capacity import (
        _admit_backing_volume, _control_directory, load_acquisition_verification_reserve,
        load_capacity_policy,
    )
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity

    live, component, signals = (Path(value).resolve(strict=True) for value in (live, component, signals))
    device = live.stat().st_dev
    for destination in (Path(operations).resolve(), Path(accepted_signals).resolve()):
        existing = destination
        while not existing.exists():
            if existing == existing.parent:
                raise ValueError("prepared addition has no existing destination ancestor")
            existing = existing.parent
        if existing.stat().st_dev != device:
            raise ValueError("prepared addition destinations must use the live filesystem")
    live_bytes = _addition_tree_logical_bytes(live)
    component_bytes = _addition_tree_logical_bytes(component)
    signal_bytes = _addition_tree_logical_bytes(signals)
    measured = live if resume_candidate is None else Path(resume_candidate).resolve(strict=True)
    if resume_candidate is not None:
        if measured == live or live in measured.parents or measured in live.parents or measured.stat().st_dev != device:
            raise ValueError("resumed addition requires an isolated same-filesystem candidate")
        _addition_tree_logical_bytes(measured)  # Retain the redirect/member gate.
    curve_bytes = sum((measured / name).stat().st_size for name in ("marks.jsonl", "benchmark_history.json")
                      if (measured / name).is_file())
    execution_bytes = sum((measured / name).stat().st_size for name in ("orders.jsonl", "fills.jsonl")
                          if (measured / name).is_file())
    # The bounded repair writes only the explicit mark/benchmark files below
    # (budgeted separately), without a second full rewrite of historical data.
    clone_slack = 4 * 1024**3 if scoped_flat_curves else max(live_bytes // 10, 4 * 1024**3)
    # Two complete private component copies plus one stream append bounded by
    # the component size. Mark/benchmark staging has its own explicit budget.
    component_growth = (3 if scoped_flat_curves else 4) * component_bytes
    growth = ((live_bytes + component_growth + clone_slack
               if resume_candidate is None else 32 * 1024**2)
              + 2 * signal_bytes + 4 * curve_bytes + 2 * execution_bytes + 2 * 1024**3)
    if not 0 < growth < 2**63 - 1:
        raise ValueError("prepared addition growth estimate is invalid")
    controls = _control_directory(f"filesystem-{device}")
    if controls.stat().st_dev != device:
        raise ValueError("prepared addition capacity controls are on a different filesystem")
    minimum_free = max(int(load_capacity_policy()["minimum_free_bytes"]),
                       int(load_acquisition_verification_reserve()))
    key = hashlib.sha256(f"day-trade-addition:{market}:{uuid.uuid4().hex}".encode()).hexdigest()
    with reserve_capacity(controls, key=key, maximum_growth_bytes=growth,
                          capacity_bytes=2**63 - 1, minimum_free_bytes=minimum_free) as reservation:
        other = int(reservation["other_reserved_growth_bytes"]) + int(reservation["control_bytes"])
        backing = _admit_backing_volume(live, growth + minimum_free + other)
        @contextmanager
        def journal_capacity_reservation(required):
            if type(required) is not int or not 0 < required <= growth:
                raise ValueError("journal enrollment exceeds the reserved addition growth")
            _admit_backing_volume(live, required + minimum_free + other)
            yield
        yield {"maximum_growth_bytes": growth, "minimum_free_bytes": minimum_free,
               "live_logical_bytes": live_bytes, "component_logical_bytes": component_bytes,
               "signal_logical_bytes": signal_bytes, "backing_admission": backing,
               "journal_capacity_reservation": journal_capacity_reservation}


def _apply_addition(args: argparse.Namespace, plan: dict[str, Any]) -> dict[str, Any]:
    prepared = getattr(args, "prepared_addition_component", None)
    resumed = getattr(args, "resume_addition_candidate", None)
    if prepared is None and not (resumed and getattr(args, "allow_provisional_addition_history", False)):
        return _apply_addition_impl(args, plan)
    if prepared is None:
        from stockagent.live.day_trade_addition import evidence_path
        candidate = _resolved(resumed)
        prepared = evidence_path(candidate, _object(candidate / "rebuild_receipt.json")["new_mode_component"])
    target = plan["replacement"]
    if getattr(args, "recover_retained_verified_flat_gaps", False) and plan.get("research_runtime_capability"):
        plan = {**plan, "research_runtime_capability": _native_research_accounting_capability(
            retain_research_admissions=True)}
    with _prepared_addition_capacity_lease(
        live=_resolved(args.live_dir), component=_resolved(prepared),
        signals=_resolved(args.staged_signal_root), operations=_resolved(args.operations_root),
        accepted_signals=_resolved(Path(target["live_signal_output_dir"])),
        market=str(target["stable_market_id"]),
        **({"scoped_flat_curves": True} if getattr(args, "recover_retained_verified_flat_gaps", False) else {}),
        **({"resume_candidate": _resolved(resumed)} if resumed else {}),
    ) as lease:
        return _apply_addition_impl(args, plan, capacity_lease=lease)


def _apply_addition_impl(args: argparse.Namespace, plan: dict[str, Any], *,
                         capacity_lease: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Accept an independent replay, retain old accounts, then use the promoter."""
    from stockagent.live.day_trade_addition import (
        enroll_research_execution_journals, merge_addition,
        preserve_aborted_activation, validate_aborted_activation,
    )
    from stockagent.live.day_trade_maintenance import control_lease
    target, history = plan["replacement"], plan["history"]
    market = target["stable_market_id"]
    live, expected = _resolved(args.live_dir), set(plan["active_markets"])
    retained = set(plan["retained_markets"])
    root = _resolved(args.operations_root) / market
    run = root / "runs" / datetime.now(TAIPEI).strftime("%Y%m%dT%H%M%S%z")
    run.mkdir(parents=True, exist_ok=False)
    resumed = getattr(args, "resume_addition_candidate", None)
    reuse = bool(resumed) and not getattr(args, "rebuild_resumed_addition", False)
    candidate = (_resolved(resumed) if reuse else Path(tempfile.mkdtemp(prefix=f"{market}.addition.", dir=live.parent)))
    component = run / "new_mode_replay"
    stages = []
    if capacity_lease is not None:
        stages.append({"stage": "prepared_addition_capacity_admission", **{
            key: value for key, value in capacity_lease.items() if key != "journal_capacity_reservation"}})
    status_path = root / "status.json"
    if resumed:
        previous_operation = _object(status_path)
        if (previous_operation.get("status") != "failed_retryable"
                or previous_operation.get("promotion_completed") is not False
                or Path(previous_operation.get("candidate_dir", "")).resolve() != _resolved(resumed).resolve()
                or previous_operation.get("plan", {}).get("replacement") != target
                or previous_operation.get("plan", {}).get("history") != history):
            raise ValueError("resume requires this exact failed, unpromoted additive operation and scope")
    status = {"schema_version": 1, "status": "running", "plan": plan,
              "run_dir": str(run), "candidate_dir": str(candidate), "stages": stages}
    _atomic_json(status_path, status)
    config_path = Path(target["market_config_path"])
    config_bytes = config_path.read_bytes()
    raw = yaml.safe_load(config_bytes)
    if raw.get("enabled") is not False:
        raise ValueError("independent addition requires a genuinely disabled configuration")
    config = load_market_config(config_path)
    accepted_signals = _resolved(resolved_live_output_dir(config))
    signal_root = (_resolved(args.staged_signal_root) if args.staged_signal_root
                   else accepted_signals if resumed else run / "signal_root")
    # backfill --live-output-dir is an exact output directory, not a base
    # which receives another implicit model suffix.
    scoped = signal_root
    promoted = enabled = stopped = False
    maintenance = ExitStack()
    try:
        if not args.staged_signal_root and not resumed:
            stages.append(_run("signal_backfill", [sys.executable,
                str(REPO_ROOT / "scripts/backfill_tw_day_trade_open_signals.py"),
                "--market-config", str(config_path), "--start-date", history["start_date"],
                "--end-date", history["end_date"], "--live-output-dir", str(signal_root),
                "--artifact-root", str(_resolved(Path(config.output_dir)))], run_dir=run))
        # Reuse is never acceptance: inspect every summary/checkpoint first.
        isolated_configs = run / "markets"
        isolated_configs.mkdir()
        provisional = bool(getattr(args, "allow_provisional_addition_history", False))
        staged = dict(raw, enabled=not provisional, live_output_dir=str(signal_root))
        if raw.get("model_selection_path"):
            staged["model_selection_path"] = str((config_path.parent / raw["model_selection_path"]).resolve())
        staged_path = isolated_configs / config_path.name
        atomic_write_text(staged_path, yaml.safe_dump(staged, allow_unicode=True, sort_keys=False))
        start = date.fromisoformat(history["start_date"])
        end = date.fromisoformat(history["end_date"])
        _, sessions, _ = _latest_completed_session(tw_public_dir=_resolved(args.tw_public_dir), start_date=start)
        sessions = [d for d in sessions if d <= end]
        # Preserve selector model scoping while making the isolated root exact.
        # The selector owns model fields; signal verification uses its ModeSpec
        # with only this explicit output path replaced.
        staged_plan = {**plan, "replacement": {**target, "market_config_path": str(staged_path)},
                       "verification_signal_dir": str(scoped)}
        signals = _verify_generated_signals(staged_plan, sessions, isolated_configs)
        stages.append({"stage": "verify_generated_signals", **signals})
        prepared_component = getattr(args, "prepared_addition_component", None)
        if prepared_component:
            from stockagent.live.paper_journal import rebind_cloned_journals
            source_component = _resolved(prepared_component)
            if (not source_component.is_dir() or source_component == live
                    or live in source_component.parents or source_component in live.parents):
                raise ValueError("prepared addition must be a separate existing replay component")
            source_receipt = _sha256(source_component / "rebuild_receipt.json")
            source_state = _sha256(source_component / "state.json")
            shutil.copytree(source_component, component, ignore=shutil.ignore_patterns("*.lock", ".lock"))
            rebind_cloned_journals(source_component, component)
            prepared_acceptance = _verify_prepared_addition_component(
                component, market=market, checkpoint_fingerprint=str(target["checkpoint_fingerprint"]),
                initial_capital=float(target["initial_capital_twd"]), sessions=sessions,
                verified_signals=signals["verified_artifacts"], allow_provisional_research=provisional)
            if (_sha256(source_component / "rebuild_receipt.json") != source_receipt
                    or _sha256(source_component / "state.json") != source_state
                    or prepared_acceptance["rebuild_receipt_sha256"] != source_receipt
                    or prepared_acceptance["state_sha256"] != source_state):
                raise RuntimeError("prepared addition changed while being copied and verified")
            stages.append({"stage": "verify_prepared_addition_component", **prepared_acceptance})
            from stockagent.live.day_trade_addition import finalize_completed_replay_entries
            finalization = finalize_completed_replay_entries(component, live=live, market=market,
                completed_day=end, recorded_at=datetime.now(TAIPEI))
            if finalization is not None:
                stages.append({"stage": "finalize_expired_replay_entries", "receipt": finalization})
        if accepted_signals.exists():
            # A previous failed operation may already have published these exact
            # immutable signals. Never replace a different accepted artifact.
            for source in scoped.rglob("*"):
                if source.is_file():
                    target_file = accepted_signals / source.relative_to(scoped)
                    if not target_file.is_file() or _sha256(source) != _sha256(target_file):
                        raise ValueError("accepted signal root differs from the independently verified candidate")
        else:
            accepted_signals.parent.mkdir(parents=True, exist_ok=True)
            pending = Path(tempfile.mkdtemp(prefix=".signals-addition.", dir=accepted_signals.parent))
            shutil.copytree(scoped, pending, dirs_exist_ok=True)
            os.replace(pending, accepted_signals)
        if not reuse and not prepared_component:
            stages.append(_run("new_mode_replay", [sys.executable,
            str(REPO_ROOT / "scripts/rebuild_tw_day_trade_open_price_replay.py"),
            "--markets-dir", str(isolated_configs), "--only-market", market,
            "--single-market-signal-dir", str(accepted_signals), "--state-dir", str(component),
            "--start-date", history["start_date"], "--end-date", history["end_date"],
            "--benchmark-state-source", str(live / "state.json"),
            "--benchmark-history-source", str(live / "benchmark_history.json"),
                "--replay-intraday-kbars",
                *_addition_replay_flags(args, market=market, live=live)], run_dir=run))
        def curves(state_dir, stage):
            if stage == "combined_minute_curves" and getattr(args, "recover_retained_verified_flat_gaps", False):
                from stockagent.live.day_trade_addition import adopt_isolated_addition_curves, evidence_path, prepare_retained_flat_gap_curves
                addition_receipt = _object(state_dir / "rebuild_receipt.json")
                output = evidence_path(state_dir, addition_receipt["new_mode_component"]).parent / "retained_curves"
                observed = datetime.fromisoformat(plan["retained_minute_endpoint_preflight"]["verified_flat_gap_repair"]["reconstructed_at"])
                projection = prepare_retained_flat_gap_curves(state_dir, output, reconstructed_at=observed)
                if projection["repair"] != plan["retained_minute_endpoint_preflight"]["verified_flat_gap_repair"]:
                    raise RuntimeError("retained scope or sources changed after the plan")
                return {"stage": stage, "isolated_curve_adoption": adopt_isolated_addition_curves(
                    state_dir, output, live=live, provisional_opening_cost_targets=projection["cost"],
                    provisional_opening_first_bar_targets=projection["first_bar"])}
            state = _object(state_dir / "state.json")
            carried = any(mode.get("margin_carry_contract") for mode in state["modes"].values())
            flags = ["--revalue-carried-marks"] if carried else ["--repair-unverified-strategy-marks"]
            scoped_recovery = (stage == "combined_minute_curves"
                               and getattr(args, "recover_retained_cash_curve_gaps", False))
            output = run / stage
            if scoped_recovery:
                from stockagent.live.day_trade_addition import evidence_path
                addition_receipt = _object(state_dir / "rebuild_receipt.json")
                output = evidence_path(state_dir, addition_receipt["new_mode_component"]).parent / "retained_curves"
                flags.extend(("--preserve-addition-component", "--recover-proven-cash-sessions"))
                flags.append("--complete-opening-prices-from-local-backup")
                recovery = (plan.get("retained_minute_endpoint_preflight") or {}).get("cash_and_opening_recovery") or {}
                for item in recovery.get("opening_projection_repairs", []):
                    flags.extend(("--repair-replayed-opening-endpoint", item))
                for item in plan.get("provisional_retained_opening_cost_valuation", []):
                    flags.extend(("--provisional-opening-cost-valuation", item))
                for item in plan.get("provisional_retained_opening_first_bar_valuation", []):
                    flags.extend(("--provisional-opening-first-bar-valuation", item))
            command = [sys.executable,
                str(REPO_ROOT / "scripts/rebuild_tw_day_trade_minute_curves.py"),
                "--state-dir", str(state_dir), "--start-date", history["start_date"],
                "--end-date", history["end_date"], "--output-dir", str(output),
                "--simulation", *([] if scoped_recovery else ["--fetch-missing-kbars"]), *flags,
                "--revalue-opening-marks"]
            if not scoped_recovery:
                command.append("--publish")
            for day in sessions:
                command.extend(("--expected-session-date", day.isoformat()))
            for item in state["modes"]:
                command.extend(("--expected-market", item))
            result = _run(stage, command, run_dir=run)
            if scoped_recovery:
                from stockagent.live.day_trade_addition import adopt_isolated_addition_curves
                result["isolated_curve_adoption"] = adopt_isolated_addition_curves(
                    state_dir, output, live=live, provisional_opening_cost_targets={
                        tuple(item.rsplit(":", 2)) for item in
                        plan.get("provisional_retained_opening_cost_valuation", [])},
                    provisional_opening_first_bar_targets={tuple(item.rsplit(":", 2)) for item in
                        plan.get("provisional_retained_opening_first_bar_valuation", [])})
            return result
        if not reuse:
            if not prepared_component:
                stages.append(curves(component, "new_mode_minute_curves"))
            aborted_candidate = None
            if resumed and market in (_object(live / "state.json").get("modes") or {}):
                aborted_candidate = _resolved(resumed)
            else:
                _flat_live_state(live, retained)
            addition = merge_addition(live, component, candidate, added_market=market,
                                      aborted_activation_candidate=aborted_candidate,
                                      allow_provisional_research_market=market if provisional else None,
                                      pin_research_model=provisional)
            stages.append({"stage": "retain_old_accounts_and_execution_bytes", "receipt": addition})
            stages.append(curves(candidate, "combined_minute_curves"))
        else:
            candidate_state = _object(candidate / "state.json")
            added_mode = candidate_state["modes"][market]
            if (set(candidate_state["modes"]) != expected
                    or added_mode.get("checkpoint_fingerprint") != target["checkpoint_fingerprint"]
                    or added_mode.get("initial_capital_twd") != target["initial_capital_twd"]):
                raise ValueError("resumed candidate model/capital/mode set differs")
            if market in (_object(live / "state.json").get("modes") or {}):
                stages.append({"stage": "preserve_aborted_unfunded_activation",
                               "receipt": preserve_aborted_activation(live, candidate)})
            stages.append({"stage": "reuse_candidate_not_acceptance", "candidate": str(candidate),
                           "previous_run_dir": previous_operation["run_dir"]})
        if provisional:
            if capacity_lease is None:
                raise RuntimeError("provisional journal preparation requires the held capacity lease")
            journal = enroll_research_execution_journals(
                candidate, live=live,
                capacity_reservation=capacity_lease["journal_capacity_reservation"])
            stages.append({"stage": "prepare_private_research_execution_journals", "receipt": journal})
        promote = [sys.executable, str(REPO_ROOT / "scripts/promote_tw_day_trade_replay.py"),
                   "--live-dir", str(live), "--candidate-dir", str(candidate), "--added-market", market]
        for item in sorted(expected):
            promote.extend(("--expected-market", item))
        # The canonical promoter performs full validation before invoking
        # cutover. A second validate-only subprocess would repeat the entire
        # history audit with no additional mutation boundary or evidence.
        enabled_text = yaml.safe_dump(dict(raw, enabled=True), allow_unicode=True, sort_keys=False)
        def cutover():
            nonlocal stopped, enabled
            stages.append({"stage": "validate_addition", "validation_owner": "canonical_promoter_current_invocation",
                           "completed_before_writer_drain": True, "duplicate_full_validation_performed": False})
            maintenance.enter_context(control_lease(owner=f"add-mode:{market}:{run.name}", timeout_seconds=90))
            if _object(candidate / "rebuild_receipt.json").get("aborted_activation"):
                validate_aborted_activation(candidate, live=live)
            else:
                _flat_live_state(live, retained)
            research = plan.get("research_runtime_capability")
            if research is not None:
                current = _native_research_accounting_capability(**(
                    {"retain_research_admissions": True} if research.get("retained_research_admissions") else {}))
                if current != research:
                    raise RuntimeError("native research accounting capability changed before cutover")
            subprocess.run(["systemctl", "stop", SIMULATION_SERVICE], check=True)
            stopped = True
            if config_path.read_bytes() != config_bytes:
                raise RuntimeError("candidate configuration changed while staging; refusing to overwrite")
            _atomic_json(run / "configuration_rollback.json", {"path": str(config_path), "content": config_bytes.decode()})
            atomic_write_text(config_path, enabled_text)
            enabled = True
        _atomic_json(status_path, status)
        stages.append(_promote_with_cutover(promote, before_exchange=cutover,
                                            stage="promote_addition", run_dir=run))
        promoted = True
        stages.append({"stage": "include_added_mode_in_discord_schedule",
                       "receipt": _ensure_discord_deployment_schedule(market, run_dir=run)})
        subprocess.run(["systemctl", "start", SIMULATION_SERVICE], check=True)
        stopped = False
        _wait_active(SIMULATION_SERVICE)
        sync = _wait_engine_sync(live, expected)
        previous = _object(_resolved(DISCORD_STATUS_PATH)).get("run_id", "")
        discord_restart = _restart_and_wait_active(DISCORD_SERVICE)
        discord = _wait_discord_ready(expected_engine_run_id=str(sync.get("engine_run_id") or ""),
            expected_markets=expected, target_market=market,
            checkpoint_fingerprint=str(target["checkpoint_fingerprint"]), previous_run_id=str(previous))
        public_restart = _restart_and_wait_active(PUBLIC_SERVICE)
        dashboard = _verify_dashboard(market=market, start_date=history["start_date"],
            end_date=history["end_date"], expected_markets=expected)
        promotion = _object(live / "promotion_receipt.json")
        if (promotion["acceptance"]["minute_curve_validation"]["validated_rows"]
                != history["expected_strategy_minute_rows"]):
            raise RuntimeError("combined minute count does not meet the planned all-mode scope")
        provisional_history = _has_provisional_addition_history(promotion["acceptance"])
        result = {**status, "status": "complete_with_data_gaps" if dashboard["local_status"]["operational_issues"] or provisional_history else "complete",
                  "completed_at": datetime.now(TAIPEI).isoformat(), "signal_acceptance": signals,
                  "promotion_completed": True,
                  "promotion_receipt": str(live / "promotion_receipt.json"),
                  "rollback_directory": promotion["rollback_directory"], "engine_sync": sync,
                  "discord": {"run_id": discord.get("run_id"), "restart": discord_restart,
                              "warmup": discord.get("startup_inference_warmup")},
                  "public_restart": public_restart, "dashboard_acceptance": dashboard}
        _atomic_json(status_path, result)
        return result
    except Exception as exc:
        if enabled and not promoted and config_path.read_bytes() == enabled_text.encode():
            atomic_write_text(config_path, config_bytes.decode())
        _atomic_json(status_path, {**status, "status": "failed_retryable", "error_type": type(exc).__name__,
                                 "error": str(exc), "promotion_completed": promoted})
        raise
    finally:
        try:
            if stopped:
                subprocess.run(["systemctl", "start", SIMULATION_SERVICE], check=True)
        finally:
            maintenance.close()


def _prepare_replacement_candidate(args, plan, *, candidate, live_dir, sessions, run_dir, stages):
    if plan.get("operation") == "extend_history":
        proof = plan["prepared_history"]
        if _sha256(candidate / "rebuild_receipt.json") != proof["rebuild_receipt_sha256"]:
            raise RuntimeError("prepared history changed after planning")
        _require_history_source_unchanged(live_dir, proof["source_streams"])
        accepted = {"retained_decision_count": proof["retained_decision_count"],
                    "counterfactual_prefix_count": proof["counterfactual_prefix_count"],
                    "replacement_signal_markets": []}
        stages.append({"stage": "retain_decisions_and_accept_prepared_history", **accepted})
        return accepted, []
    python, replacement = sys.executable, plan["replacement"]
    start, end = str(plan["history"]["start_date"]), str(plan["history"]["end_date"])
    market = str(replacement["stable_market_id"])
    for index, repair in enumerate(plan["source_ledger_repairs"]):
        repair_dates = [date.fromisoformat(str(value)) for value in repair["session_dates"]]
        stages.append(_run(f"repair_signal_backfill_{index:02d}", [python,
            str(REPO_ROOT / "scripts/backfill_tw_day_trade_open_signals.py"),
            "--market-config", str(repair["market_config_path"]),
            "--start-date", min(repair_dates).isoformat(), "--end-date", max(repair_dates).isoformat()],
            run_dir=run_dir))
    repairs = _verify_repaired_signals(plan["source_ledger_repairs"], _resolved(args.markets_dir))
    stages.append({"stage": "verify_repaired_signals", "repairs": repairs})
    stages.append(_run("signal_backfill", [python,
        str(REPO_ROOT / "scripts/backfill_tw_day_trade_open_signals.py"),
        "--market-config", str(replacement["market_config_path"]),
        "--start-date", start, "--end-date", end], run_dir=run_dir))
    signals = _verify_generated_signals(plan, sessions, _resolved(args.markets_dir))
    stages.append({"stage": "verify_generated_signals", **signals})
    command = [python, str(REPO_ROOT / "scripts/rebuild_tw_day_trade_open_price_replay.py"),
               "--markets-dir", str(_resolved(args.markets_dir)), "--state-dir", str(candidate),
               "--start-date", start, "--end-date", end,
               "--benchmark-state-source", str(live_dir / "state.json"),
               "--source-ledger-dir", str(live_dir), "--replace-signal-market", market,
               "--reuse-retained-signal-open", "--replay-intraday-kbars"]
    for repair in plan["source_ledger_repairs"]:
        command.extend(("--allow-unpinned-market", str(repair["market"])))
    for manifest in getattr(args, "accepted_repair_manifest", ()):
        command.extend(("--accepted-repair-manifest", str(_resolved(manifest))))
    stages.append(_run("replay", command, run_dir=run_dir))
    stages.append(_run("minute_curves", [python,
        str(REPO_ROOT / "scripts/rebuild_tw_day_trade_minute_curves.py"),
        "--state-dir", str(candidate), "--start-date", start, "--end-date", end,
        "--output-dir", str(run_dir / "minute_curves"), "--simulation", "--fetch-missing-kbars",
        "--repair-unverified-strategy-marks", "--revalue-opening-marks", "--publish"], run_dir=run_dir))
    return signals, repairs


def _apply(args: argparse.Namespace, plan: dict[str, Any]) -> dict[str, Any]:
    if plan.get("status") == "blocked_retained_minute_endpoints":
        raise RuntimeError("retained completed-session minute endpoints are missing; repair and replan before copying")
    if getattr(args, "candidate_preflight", False) or plan.get("plan_complete") is False:
        raise RuntimeError("a read-only candidate preflight cannot be applied")
    if plan.get("operation") == "add_independent_mode":
        return _apply_addition(args, plan)
    replacement = plan["replacement"]
    history = plan["history"]
    market = str(replacement["stable_market_id"])
    start = date.fromisoformat(str(history["start_date"]))
    end = date.fromisoformat(str(history["end_date"]))
    _latest, sessions, _sha = _latest_completed_session(
        tw_public_dir=_resolved(args.tw_public_dir), start_date=start
    )
    sessions = [day for day in sessions if day <= end]
    live_dir = _resolved(args.live_dir)
    operations_root = _resolved(args.operations_root) / market
    operations_root.mkdir(parents=True, exist_ok=True)
    status_path = operations_root / "status.json"
    run_id = datetime.now(TAIPEI).strftime("%Y%m%dT%H%M%S%z")
    run_dir = operations_root / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    candidate = (Path(plan["prepared_history"]["candidate_dir"])
                 if plan.get("operation") == "extend_history" else Path(
                     tempfile.mkdtemp(prefix=f"{market}.replacement.", dir=live_dir.parent)))
    stages: list[dict[str, Any]] = []
    running = {
        "schema_version": 1,
        "status": "running",
        "started_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
        "plan": plan,
        "run_dir": str(run_dir),
        "candidate_dir": str(candidate),
        "stages": stages,
    }
    _atomic_json(status_path, running)
    python = sys.executable
    active_markets = [str(value) for value in plan["active_markets"]]
    expected_markets = set(active_markets)
    promoted = False
    try:
        signal_acceptance, repair_acceptance = _prepare_replacement_candidate(
            args, plan, candidate=candidate, live_dir=live_dir, sessions=sessions,
            run_dir=run_dir, stages=stages,
        )
        promote_command = [
            python,
            str(REPO_ROOT / "scripts/promote_tw_day_trade_replay.py"),
            "--live-dir",
            str(live_dir),
            "--candidate-dir",
            str(candidate),
        ]
        for active_market in active_markets:
            promote_command.extend(("--expected-market", active_market))
        stages.append(
            _run(
                "validate_promotion",
                [*promote_command, "--validate-only"],
                run_dir=run_dir,
            )
        )

        stopped = False
        maintenance = ExitStack()
        try:
            from stockagent.live.day_trade_maintenance import control_lease
            def cutover():
                nonlocal stopped
                maintenance.enter_context(control_lease(owner=f"replace-mode:{market}:{run_dir.name}", timeout_seconds=90))
                _flat_live_state(live_dir, expected_markets)
                if plan.get("operation") == "extend_history":
                    _require_history_source_unchanged(live_dir, plan["prepared_history"]["source_streams"])
                subprocess.run(["systemctl", "stop", SIMULATION_SERVICE], check=True)
                stopped = True
                _flat_live_state(live_dir, expected_markets)
                if plan.get("operation") == "extend_history":
                    _require_history_source_unchanged(live_dir, plan["prepared_history"]["source_streams"])
            stages.append(_promote_with_cutover(promote_command, before_exchange=cutover,
                                                stage="promote", run_dir=run_dir))
            promoted = True
            _atomic_json(status_path, {**running, "promotion_completed": True})
            stages.append({"stage": "confirm_discord_deployment_schedule",
                           "receipt": _ensure_discord_deployment_schedule(market, run_dir=run_dir)})
        finally:
            try:
                if (
                    stopped
                    or subprocess.run(
                        ["systemctl", "is-active", "--quiet", SIMULATION_SERVICE],
                        check=False,
                    ).returncode != 0
                ):
                    subprocess.run(["systemctl", "start", SIMULATION_SERVICE], check=True)
            finally:
                maintenance.close()

        _wait_active(SIMULATION_SERVICE)
        sync = _wait_engine_sync(live_dir, expected_markets)
        try:
            previous_discord_run_id = str(
                _object(_resolved(DISCORD_STATUS_PATH)).get("run_id") or ""
            )
        except (FileNotFoundError, json.JSONDecodeError, ValueError):
            previous_discord_run_id = ""
        discord_restart = _restart_and_wait_active(DISCORD_SERVICE)
        discord = _wait_discord_ready(
            expected_engine_run_id=str(sync.get("engine_run_id") or ""),
            expected_markets=expected_markets,
            target_market=market,
            checkpoint_fingerprint=str(replacement["checkpoint_fingerprint"]),
            previous_run_id=previous_discord_run_id,
        )
        public_restart = _restart_and_wait_active(PUBLIC_SERVICE)
        dashboard = _verify_dashboard(
            market=market,
            start_date=start.isoformat(),
            end_date=end.isoformat(),
            expected_markets=expected_markets,
        )
        promotion = _object(live_dir / "promotion_receipt.json")
        acceptance = promotion.get("acceptance") or {}
        minute = acceptance.get("minute_curve_validation") or {}
        expected_rows = int(history["expected_strategy_minute_rows"])
        if int(minute.get("validated_rows") or 0) != expected_rows:
            raise RuntimeError(
                "promoted minute-row count differs from the full active-mode contract"
            )
        runtime_issues = dashboard["local_status"]["operational_issues"]
        complete = {
            **running,
            "status": "complete_with_data_gaps" if runtime_issues else "complete",
            "promotion_completed": True,
            "completed_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
            "stages": stages,
            "signal_acceptance": signal_acceptance,
            "repair_acceptance": repair_acceptance,
            "promotion_receipt": str(live_dir / "promotion_receipt.json"),
            "rollback_directory": promotion.get("rollback_directory"),
            "engine_sync": sync,
            "discord": {
                "run_id": discord.get("run_id"),
                "restart": discord_restart,
                "warmup": discord.get("startup_inference_warmup"),
            },
            "public_restart": public_restart,
            "dashboard_acceptance": dashboard,
        }
        _atomic_json(status_path, complete)
        return complete
    except Exception as exc:
        failed = {
            **running,
            "status": "failed_retryable",
            "promotion_completed": promoted,
            "failed_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
            "error_type": type(exc).__name__,
            "error": str(exc),
            "stages": stages,
            "candidate_or_rollback_directory": str(candidate),
        }
        _atomic_json(status_path, failed)
        raise


def _verify_current(
    args: argparse.Namespace, plan: Mapping[str, Any]
) -> dict[str, Any]:
    current = plan.get("current_deployment") or {}
    if current.get("matches") is not True:
        raise RuntimeError(
            "current live deployment does not match the requested strategy/history: "
            f"{current.get('reasons') or []}"
        )
    replacement = plan["replacement"]
    history = plan["history"]
    expected_markets = {str(value) for value in plan["active_markets"]}
    live_dir = _resolved(args.live_dir)
    service_states = {
        service: subprocess.run(
            ["systemctl", "is-active", service],
            check=False,
            text=True,
            capture_output=True,
        ).stdout.strip()
        for service in (SIMULATION_SERVICE, DISCORD_SERVICE, PUBLIC_SERVICE)
    }
    inactive = [name for name, state in service_states.items() if state != "active"]
    if inactive:
        raise RuntimeError(f"required services are not active: {inactive}")
    sync = _wait_engine_sync(live_dir, expected_markets)
    discord = _wait_discord_ready(
        expected_engine_run_id=str(sync.get("engine_run_id") or ""),
        expected_markets=expected_markets,
        target_market=str(replacement["stable_market_id"]),
        checkpoint_fingerprint=str(replacement["checkpoint_fingerprint"]),
        previous_run_id="__no_current_run_has_this_id__",
        timeout_seconds=30.0,
    )
    dashboard = _verify_dashboard(
        market=str(replacement["stable_market_id"]),
        start_date=str(history["start_date"]),
        end_date=str(history["end_date"]),
        expected_markets=expected_markets,
    )
    promotion = _object(live_dir / "promotion_receipt.json")
    acceptance = promotion.get("acceptance") or {}
    runtime_issues = dashboard["local_status"]["operational_issues"]
    return {
        "schema_version": 1,
        "status": "verified_with_data_gaps" if runtime_issues or _has_provisional_addition_history(acceptance) else "verified",
        "verified_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
        "simulation_only": True,
        "production_order_possible": False,
        "replacement": replacement,
        "current_deployment": current,
        "services": service_states,
        "engine_sync": sync,
        "discord": {
            "run_id": discord.get("run_id"),
            "warmup": discord.get("startup_inference_warmup"),
        },
        "dashboard_acceptance": dashboard,
        "ending_equity_twd": (acceptance.get("ending_equity_twd") or {}).get(
            replacement["stable_market_id"]
        ),
        "final_open_positions": (acceptance.get("final_open_positions") or {}).get(
            replacement["stable_market_id"]
        ),
        "minute_curve_validation": acceptance.get("minute_curve_validation"),
        "operational_issues": runtime_issues,
    }


def _recover_promoted_consumers(args, plan, previous_operation):
    """Finish consumers after an accepted exchange; never replay/promote twice."""
    from stockagent.live.day_trade_maintenance import control_lease
    target, history = plan["replacement"], plan["history"]
    market, expected = target["stable_market_id"], set(plan["active_markets"])
    if (plan.get("operation") not in {"add_independent_mode", "extend_history"}
            or previous_operation.get("status") != "failed_retryable"
            or previous_operation.get("promotion_completed") is not True
            or not plan["current_deployment"]["matches"]
            or previous_operation.get("plan", {}).get("replacement") != target
            or previous_operation.get("plan", {}).get("history") != history):
        raise ValueError("consumer recovery requires the exact already-promoted failed operation")
    live = _resolved(args.live_dir)
    run = Path(previous_operation["run_dir"])
    status_path = _resolved(args.operations_root) / market / "status.json"
    started = datetime.now(TAIPEI)
    attempt_path = run / f"consumer_recovery_{started.strftime('%Y%m%dT%H%M%S%f%z')}.json"
    progress: dict[str, Any] = {"started_at": started.isoformat(), "stage": "control_lease",
                                "second_ledger_promotion_performed": False}
    lease_acquired = False
    with ExitStack() as recovery_context:
        try:
            recovery_context.enter_context(control_lease(owner=f"deployed-consumer-recovery:{market}", timeout_seconds=90))
            lease_acquired = True
            progress["stage"] = "flat_and_engine_sync"
            _flat_live_state(live, expected)
            sync = _wait_engine_sync(live, expected)
            progress["engine_sync"] = sync
            progress["stage"] = "promoted_minute_scope"
            promotion = _object(live / "promotion_receipt.json")
            if promotion["acceptance"]["minute_curve_validation"]["validated_rows"] != history["expected_strategy_minute_rows"]:
                raise RuntimeError("consumer recovery minute scope differs")
            progress["stage"] = "current_consumer_admission"
            env_current = _native_engine_env_input_current()
            try:
                discord = _wait_discord_ready(expected_engine_run_id=sync["engine_run_id"],
                    expected_markets=expected, target_market=market,
                    checkpoint_fingerprint=target["checkpoint_fingerprint"], previous_run_id="",
                    timeout_seconds=1.0)
            except RuntimeError:
                discord = None
            progress["stage"] = "schedule_update"
            schedule = _ensure_discord_deployment_schedule(market, run_dir=run,
                request_warmup=discord is None or not env_current)
            progress["schedule_update"] = schedule
            if schedule.get("environment_changed") or not env_current:
                # Both native roles pin this file. Reload only after a proven
                # input-generation change; never strand an engine on the old
                # inode or re-promote a ledger to refresh configuration.
                progress["stage"] = "engine_env_rebind"
                _flat_live_state(live, expected)
                progress["engine_restart"] = _restart_and_wait_active(SIMULATION_SERVICE)
                sync = _wait_engine_sync(live, expected)
                progress["engine_sync"] = sync
                discord = None
            progress["stage"] = "discord_warmup"
            if discord is None:
                previous_run = _object(_resolved(DISCORD_STATUS_PATH)).get("run_id", "")
                restart = _restart_and_wait_active(DISCORD_SERVICE)
                progress["discord_restart"] = restart
                discord = _wait_discord_ready(expected_engine_run_id=sync["engine_run_id"],
                    expected_markets=expected, target_market=market,
                    checkpoint_fingerprint=target["checkpoint_fingerprint"], previous_run_id=str(previous_run))
            else:
                restart = {"service": DISCORD_SERVICE, "active": True, "restarted": False,
                           "reason": "current_same_run_warmup_and_engine_ack_verified"}
                progress["discord_restart"] = restart
            progress["discord_run_id"] = discord.get("run_id")
            progress["stage"] = "dashboard_acceptance"
            try:
                _wait_active(PUBLIC_SERVICE, timeout_seconds=1.0)
                dashboard = _verify_dashboard(market=market, start_date=history["start_date"],
                                             end_date=history["end_date"], expected_markets=expected)
            except TimeoutError as exc:
                # A cold canonical index can outlive the HTTP deadline while
                # its owner remains healthy. Restarting destroys that work and
                # repeats the same timeout. Preserve the real failure and let
                # a later same-promotion recovery verify the finished readback.
                progress["public_initial_acceptance_error"] = str(exc)
                progress["stage"] = "dashboard_readback_timeout"
                progress["public_restart"] = {"service": PUBLIC_SERVICE, "restarted": False,
                    "reason": "http_timeout_does_not_prove_owner_failure"}
                raise
            except Exception as exc:
                progress["public_initial_acceptance_error"] = str(exc)
                progress["stage"] = "public_restart"
                public = _restart_and_wait_active(PUBLIC_SERVICE)
                progress["public_restart"] = public
                progress["stage"] = "dashboard_acceptance"
                dashboard = _verify_dashboard(market=market, start_date=history["start_date"],
                                             end_date=history["end_date"], expected_markets=expected)
            else:
                public = {"service": PUBLIC_SERVICE, "active": True, "restarted": False,
                          "reason": "current_history_mode_union_and_ledger_sync_verified"}
                progress["public_restart"] = public
        except Exception as exc:
            progress.update(status="failed_retryable", error=str(exc), finished_at=datetime.now(TAIPEI).isoformat())
            _atomic_json(attempt_path, progress)
            failed = {**previous_operation, "status": "failed_retryable", "error": str(exc),
                      "previous_consumer_failure": previous_operation.get("error"),
                      "consumer_recovery": progress, "consumer_recovery_receipt": str(attempt_path),
                      "promotion_completed": True, "second_ledger_promotion_performed": False}
            if lease_acquired:
                _atomic_json(status_path, failed)
            raise
        else:
            completed_status = "complete_with_data_gaps" if (
                dashboard["local_status"]["operational_issues"]
                or _has_provisional_addition_history(promotion.get("acceptance") or {})
            ) else "complete"
            progress.update(status=completed_status, stage="complete", finished_at=datetime.now(TAIPEI).isoformat())
            _atomic_json(attempt_path, progress)
            result = {**previous_operation,
                "status": completed_status,
                "previous_consumer_failure": previous_operation.get("error"), "error": None,
                "consumer_recovered_at": datetime.now(TAIPEI).isoformat(), "promotion_completed": True,
                "completed_at": datetime.now(TAIPEI).isoformat(), "schedule_update": schedule,
                "promotion_receipt": str(live / "promotion_receipt.json"),
                "rollback_directory": promotion["rollback_directory"], "engine_sync": sync,
                "discord": {"run_id": discord.get("run_id"), "restart": restart,
                            "warmup": discord.get("startup_inference_warmup")},
                "public_restart": public, "dashboard_acceptance": dashboard,
                "consumer_recovery": progress, "consumer_recovery_receipt": str(attempt_path),
                "second_ledger_promotion_performed": False}
            _atomic_json(status_path, result)
            return result


def main() -> None:
    args = _cli_args or _prepare_action()
    if args is None:
        return
    plan = _build_plan(args)
    if args.action == "plan":
        print(json.dumps(plan, ensure_ascii=False, indent=2, sort_keys=True))
        return
    if args.action == "verify":
        print(
            json.dumps(
                _verify_current(args, plan),
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            )
        )
        return
    if plan["status"] == "already_current":
        status_path = _resolved(args.operations_root) / plan["replacement"]["stable_market_id"] / "status.json"
        prior = _object(status_path) if status_path.is_file() else {}
        if (args.add_mode or args.history_extension) and prior.get("status") == "failed_retryable" and prior.get("promotion_completed") is True:
            print(json.dumps(_recover_promoted_consumers(args, plan, prior), ensure_ascii=False, indent=2, sort_keys=True))
            return
        print(json.dumps(plan, ensure_ascii=False, indent=2, sort_keys=True))
        return
    operations_root = _resolved(args.operations_root) / str(
        plan["replacement"]["stable_market_id"]
    )
    operations_root.mkdir(parents=True, exist_ok=True)
    lock_path = operations_root / "switch.lock"
    with lock_path.open("a+", encoding="utf-8") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("another strategy switch is active") from exc
        result = _apply(args, plan)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
