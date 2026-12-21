#!/usr/bin/env python3
"""Rebuild day-trade paper sessions from official opens and 09:01 prices.

The active replay contract uses the official 09:00 session open only for model
inference and whole-lot sizing. Execution starts from the observed
right-labelled 09:01 minute and sweeps each frozen signed target through the
second, third and later completed minutes, reductions before additions, until
filled or the 13:20 exit window begins. Each symbol/minute has one shared 50%
whole-lot volume budget. Price is minute VWAP when amount and normalized share
volume are valid, otherwise the source-published KBar Close. Missing bars
contribute no price or capacity; no Bid/Ask, carried last price, opening-price
fill, or adverse-tick substitute is allowed. This is explicitly counterfactual
and is never labelled as a live exchange fill.

Legacy forensic modes remain available. With
``--paper-market-at-best`` it queries each actionable symbol's first
historical Shioaji level-one quote during the 09:00 minute.  Buys and covers use
the best ask; sells and shorts use the best bid, and the complete requested
paper quantity is filled at that observed price without claiming exchange
depth or queue priority. If the required side is unavailable, the row is
separately labelled and filled at the official session open moved one adverse
legal tick. The fallback is never represented as a received book or broker fill.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import replace
from datetime import date, datetime, time, timedelta
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import re
import sys
import time as time_module
from typing import Any, Callable, Iterable, Mapping
from zoneinfo import ZoneInfo

import numpy as np
import polars as pl
from stockagent.data import polars_io as source_pl
from stockagent.data.working_parquet import source_exists

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.run_tw_day_trade_simulation import (  # noqa: E402
    _mode_specs, _rule_data_dir, _research_terminal_contexts_from_loaded,
)
from stockagent.live.paper_journal import open_paper_journal
from downloader.download_tw_public_data import (  # noqa: E402
    DEFAULT_DATASETS,
    _parse_historical_response_content,
    _validated_taiex_session_dates,
)
from stockagent.live.tw_day_trade_simulation import (  # noqa: E402
    _unbounded_paper_etf,
    ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
    ENTRY_FILL_POLICY_CAUSAL_BOOK,
    ENTRY_FILL_POLICY_CAUSAL_BOOK_ELSE_OPEN_TICK,
    ENTRY_FILL_POLICY_MARKET_AT_BEST_ELSE_OPEN_TICK,
    ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901,
    ModeSpec,
    REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
    REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL,
    REPLAY_FULL_COUNTERFACTUAL_CONTRACTS,
    MARGIN_CARRY_CONTRACT,
    EXECUTION_REALISM_CONTRACT,
    ENTRY_PRICE_GUARD_CONTRACT,
    HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
    INTERRUPTED_MINUTE_REPLAY_CONTRACTS,
    HISTORICAL_OPEN_FALLBACK_CONTRACT,
    TERMINAL_CLOSE_UNLIMITED_CONTRACT,
    TwDayTradeSimulationEngine,
    load_live_eligibility,
)
from stockagent.live.quote_provider import (  # noqa: E402
    fetch_shioaji_historical_stock_0901_vwaps,
    fetch_shioaji_historical_stock_entry_books,
    fetch_shioaji_stock_snapshots,
    load_local_stock_0901_vwaps,
    observed_0901_minute_volume_lots,
    resolve_observed_minute_execution_price,
)
from stockagent.data.tw_price_rules import (  # noqa: E402
    TW_ORDER_PRICE_CONTRACT_VERSION,
    move_price_ticks_numpy,
)
from stockagent.data.tw_security import classify_tw_stock_or_etf  # noqa: E402
from stockagent.live.benchmark_history_projection import (  # noqa: E402
    write_benchmark_projection,
)
from stockagent.live.minute_source_paths import (  # noqa: E402
    DEFAULT_LOCAL_MINUTE_ROOTS as DEFAULT_MINUTE_DATA_ROOTS,
)
from stockagent.live.signal_artifacts import read_execution_weight_rows  # noqa: E402
from stockagent.live.tw_day_trade_nontrade import (  # noqa: E402
    CONTRACT as NONTRADE_CONTRACT,
    apply_nontrade_observation,
    select_pinned_last_minute_observations,
)


TAIPEI = ZoneInfo("Asia/Taipei")
PAPER_LIQUIDITY_LOTS = 1_000_000_000.0
DEFAULT_TWSE_DAILY_OHLCV_PATH = Path(
    "/srv/stockagent-live/data_tw_public/twse_daily_ohlcv.parquet"
)
DEFAULT_TPEX_DAILY_OHLCV_PATH = Path(
    "/srv/stockagent-live/data_tw_public/tpex_daily_ohlcv.parquet"
)
MINUTE_VOLUME_PARTICIPATION = 0.50
HISTORICAL_KBAR_FILL_CONTRACT = (
    "historical_1m_ohlcv_counterfactual_not_executable_bid_ask"
)
HISTORICAL_FULL_KBAR_FILL_CONTRACT = (
    "historical_1m_ohlcv_full_target_counterfactual_no_liquidity_claim_v1"
)
HISTORICAL_OFFICIAL_CLOSE_FILL_CONTRACT = (
    "historical_official_close_auction_counterfactual_no_depth_claim"
)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open_paper_journal(path) as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _finite(value: object) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) and parsed > 0.0 else None


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    temporary.replace(path)


def _retain_benchmark_history(source_path: Path, state_dir: Path) -> dict[str, Any]:
    """Carry the read-only dashboard benchmark ledger into a replay candidate."""

    source_path = source_path.resolve()
    raw = source_path.read_bytes()
    payload = json.loads(raw)
    if not isinstance(payload, dict) or not isinstance(payload.get("marks"), list):
        raise ValueError(f"invalid benchmark history ledger: {source_path}")
    required_origins = {
        "benchmark_0050",
        "benchmark_2330",
        "benchmark_tx_continuous",
    }
    origins = payload.get("origins") or {}
    if not isinstance(origins, Mapping) or not required_origins.issubset(origins):
        raise ValueError(
            "benchmark history source is incomplete: "
            f"{sorted(required_origins - set(origins))}"
        )
    destination = state_dir / "benchmark_history.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_suffix(destination.suffix + ".tmp")
    temporary.write_bytes(raw)
    temporary.replace(destination)
    projection = write_benchmark_projection(
        state_dir=state_dir,
        source_path=destination,
        source_sha256=hashlib.sha256(raw).hexdigest(),
        origins=origins,
        marks=payload["marks"],
        created_at=str(payload.get("created_at") or datetime.now(TAIPEI).isoformat()),
    )
    return {
        "path": str(source_path),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "marks": len(payload["marks"]),
        "origins": sorted(origins),
        "destination": str(destination),
        **projection,
    }


def _retained_rule_response_kind(dataset: str, raw: bytes) -> str:
    """Identify the retained official schema without changing its contents."""

    if dataset != "twse_day_trade_eligibility":
        return "json"
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"retained {dataset} receipt is not valid JSON") from exc
    return "twse_day_trade_openapi_json" if isinstance(payload, list) else "json"


def _is_weekend(day: date) -> bool:
    return day.weekday() >= 5


def _require_received_entry_book(specs: list[ModeSpec]) -> None:
    causal_markets = sorted(
        spec.market
        for spec in specs
        if spec.entry_fill_policy == ENTRY_FILL_POLICY_CAUSAL_BOOK
    )
    if causal_markets:
        raise RuntimeError(
            "open-only replay is retired for causal best-quote execution; "
            "official open data has no received best bid/ask or displayed depth "
            f"for markets={causal_markets}"
        )


def _latest_valid_signal(
    spec: ModeSpec,
    trading_date: date,
    *,
    preferred_signal_id: str | None = None,
    pinned_artifact: Mapping[str, Any] | None = None,
) -> tuple[datetime, Path, Path, dict[str, Any], list[dict[str, Any]]]:
    ranked: list[tuple[datetime, Path, Path, dict[str, Any]]] = []
    day = trading_date.isoformat()
    if pinned_artifact is not None:
        summary_path = Path(str(pinned_artifact["summary_path"]))
        weights_path = Path(str(pinned_artifact["weights_path"]))
        if (not preferred_signal_id or not summary_path.is_absolute()
                or weights_path not in {
                    summary_path.with_name("target_weights.parquet"),
                    summary_path.with_name("execution_weights.json"),
                }):
            raise ValueError("invalid pinned signal artifact identity")
        for key, path in (("summary", summary_path), ("weights", weights_path)):
            if _sha256(path) != pinned_artifact[f"{key}_sha256"]:
                raise ValueError(f"pinned signal {key} hash changed: {path}")
        if pinned_artifact.get("open_input_path"):
            path = Path(pinned_artifact["open_input_path"])
            if _sha256(path) != pinned_artifact["open_input_sha256"]:
                raise ValueError(f"pinned signal open input hash changed: {path}")
        candidates = [summary_path]
    else:
        candidates = spec.live_output_dir.glob(f"{day}*/**/summary.json")
    for summary_path in candidates:
        try:
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            generated_at = datetime.fromisoformat(str(summary.get("generated_at")))
        except (OSError, TypeError, ValueError):
            continue
        if generated_at.tzinfo is None:
            generated_at = generated_at.replace(tzinfo=TAIPEI)
        generated_at = generated_at.astimezone(TAIPEI)
        is_counterfactual = bool(summary.get("counterfactual_signal_regeneration"))
        if is_counterfactual:
            try:
                replay_effective_at = datetime.fromisoformat(
                    str(summary.get("replay_effective_signal_at"))
                )
            except (TypeError, ValueError):
                continue
            if replay_effective_at.tzinfo is None:
                replay_effective_at = replay_effective_at.replace(tzinfo=TAIPEI)
            replay_effective_at = replay_effective_at.astimezone(TAIPEI)
            provenance = summary.get("counterfactual_open_provenance")
            counterfactual_contract_valid = (
                replay_effective_at.date() == trading_date
                and bool(summary.get("simulation_only"))
                and summary.get("production_order_possible") is False
                and isinstance(provenance, dict)
                and str(provenance.get("source") or "") == "official_daily_session_open"
                and bool(provenance.get("input_path"))
                and bool(provenance.get("input_sha256"))
            )
        else:
            counterfactual_contract_valid = False
        weights_path = (Path(pinned_artifact["weights_path"]) if pinned_artifact is not None
                        else summary_path.with_name("target_weights.parquet"))
        if pinned_artifact is None and not weights_path.is_file():
            execution_path = summary_path.with_name("execution_weights.json")
            declared = summary.get("execution_weights_path")
            if declared and execution_path.is_file():
                if Path(str(declared)).resolve() != execution_path.resolve():
                    raise ValueError(f"execution weights escaped signal directory: {summary_path}")
                weights_path = execution_path
        if weights_path.name == "execution_weights.json":
            declared = summary.get("execution_weights_path")
            if not declared or Path(str(declared)).resolve() != weights_path.resolve():
                raise ValueError(f"execution weights escaped signal directory: {summary_path}")
        if (
            (preferred_signal_id and summary.get("signal_id") != preferred_signal_id)
            or str(summary.get("market") or "")
            != str(spec.signal_market or spec.market)
            or str(summary.get("execution_mode") or "") != "tw_day_trade"
            or not bool(summary.get("live_session_open_feature_applied"))
            or not (
                generated_at.date() == trading_date or counterfactual_contract_valid
            )
            or not weights_path.is_file()
        ):
            continue
        ranked.append((generated_at, summary_path, weights_path, summary))
    if not ranked:
        preferred = f" signal_id={preferred_signal_id!r}" if preferred_signal_id else ""
        raise FileNotFoundError(
            f"{spec.market}: no open-feature-applied live signal for {day}{preferred}"
        )
    generated_at, summary_path, weights_path, summary = max(
        ranked, key=lambda item: item[0]
    )
    if weights_path.name == "execution_weights.json":
        rows = read_execution_weight_rows(
            weights_path, market=str(spec.signal_market or spec.market),
            signal_id=str(summary.get("signal_id") or ""),
        )
        if summary.get("symbol_count") is not None and len(rows) != int(summary["symbol_count"]):
            raise ValueError(f"execution weights row count differs from published signal: {weights_path}")
    else:
        rows = pl.read_parquet(weights_path).to_dicts()
    if pinned_artifact is not None:
        for key, path in (("summary", summary_path), ("weights", weights_path)):
            if _sha256(path) != pinned_artifact[f"{key}_sha256"]:
                raise ValueError(f"pinned signal {key} changed during read: {path}")
        if pinned_artifact.get("open_input_path"):
            path = Path(pinned_artifact["open_input_path"])
            if _sha256(path) != pinned_artifact["open_input_sha256"]:
                raise ValueError(f"pinned signal open input changed during read: {path}")
    if not rows:
        raise ValueError(f"{weights_path} contains no target rows")
    return generated_at, summary_path, weights_path, summary, rows


def _accepted_repair_signal_lineage(
    source_ledger_dir: Path, manifests: tuple[Path, ...],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Resolve only explicitly supplied, applied and byte-pinned paper repairs.

    A later registration by itself is not a replacement authority. Preserve the
    original decisions for v2 (which repaired execution only); v1 explicitly
    regenerated a lost signal and therefore owns its own decision artifact.
    """
    contracts = {
        "never_filled_missing_open_append_only_minute_repair_v1",
        "never_filled_original_signal_append_only_minute_repair_v2",
        "missing_completed_session_append_only_minute_repair_v1",
    }
    result: dict[tuple[str, str], dict[str, Any]] = {}
    for manifest_path in manifests:
        manifest_path = manifest_path.resolve(strict=True)
        raw = manifest_path.read_bytes()
        receipt = json.loads(raw)
        contract = receipt.get("contract")
        if (contract not in contracts or receipt.get("status") != "applied"
                or receipt.get("simulation_only") is not True
                or receipt.get("production_order_possible") is not False
                or receipt.get("original_journals_retained") is not True
                or Path(str(receipt.get("live_dir") or "")).resolve() != source_ledger_dir.resolve()):
            raise ValueError(f"not an applied repair for this source ledger: {manifest_path}")
        pins: dict[Path, str] = {}
        for pin in receipt.get("source_pins") or ():
            path = Path(str(pin["path"])).resolve(strict=True)
            digest = str(pin["sha256"])
            if path in pins and pins[path] != digest:
                raise ValueError(f"conflicting repair source pins: {path}")
            pins[path] = digest
        applied = {str(row["session_date"]): str(row["signal_id"])
                   for row in receipt.get("applied_sessions") or ()}
        for session in receipt.get("sessions") or ():
            day = date.fromisoformat(str(session["session_date"])).isoformat()
            market = str(receipt.get("market") or "")
            original = session["original"]
            original_id = str(original["signal_id"])
            repaired_id = applied.get(day, "")
            preserve = contract.endswith("_v2")
            missing_session = contract == "missing_completed_session_append_only_minute_repair_v1"
            invalid_missing_session = missing_session and (
                receipt.get("append_missing_session") is not True
                or repaired_id != original_id
                or not str((receipt.get("anchor") or {}).get("session_date") or "")
                or str(receipt["anchor"]["session_date"]) >= day)
            if (not market or not repaired_id or invalid_missing_session
                    or (not missing_session and repaired_id == original_id)
                    or (preserve and (receipt.get("preserve_original_signal") is not True
                        or original.get("original_weights_preserved") is not True
                        or not repaired_id.startswith(original_id + ":minute-repair:")))):
                raise ValueError(f"incomplete applied repair identity: {manifest_path}: {day}")
            summary_path = Path(session["summary_path"]).resolve(strict=True)
            weights_path = summary_path.with_name("target_weights.parquet")
            for path in (Path(original["summary_path"]).resolve(strict=True),
                         Path(original["weights_path"]).resolve(strict=True), summary_path, weights_path):
                if path not in pins or _sha256(path) != pins[path]:
                    raise ValueError(f"accepted repair source hash changed or absent: {path}")
            canonical_id = original_id if preserve else repaired_id
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
            if summary.get("signal_id") != canonical_id:
                raise ValueError(f"repair decision artifact identity differs: {summary_path}")
            key = (day, market)
            proof = {"contract": contract, "original_signal_id": original_id,
                     "repair_signal_id": repaired_id, "canonical_signal_id": canonical_id,
                     "manifest_path": str(manifest_path), "manifest_sha256": hashlib.sha256(raw).hexdigest(),
                     "summary_path": str(summary_path), "summary_sha256": pins[summary_path],
                     "weights_path": str(weights_path), "weights_sha256": pins[weights_path]}
            if key in result and result[key] != proof:
                raise ValueError(f"conflicting applied repair receipts: {key}")
            result[key] = proof
    return result


def _source_ledger_signal_artifacts(
    source_ledger_dir: Path,
    signal_ids: Mapping[tuple[str, str], str],
    *, accepted_repair_manifests: tuple[Path, ...] = (),
) -> dict[tuple[str, str], dict[str, str]]:
    """Resolve accepted artifact bytes, not a same-named regeneration.

    Replay receipts may reference isolated signals outside today's live output.
    Added accounts have their own receipts. Missing legacy receipt entries may
    still use ID lookup, but a declared missing/changed/conflicting artifact is
    never replaced with a newer file that happens to reuse its signal_id.
    """
    artifacts: dict[tuple[str, str], dict[str, str]] = {}

    def accept(day: str, row: Mapping[str, Any]) -> None:
        key = (day, str(row.get("market") or ""))
        if key not in signal_ids or row.get("signal_id") != signal_ids[key]:
            return
        summary = row.get("summary_path") or row.get("signal_source_path")
        weights = row.get("weights_path") or row.get("target_weights_path")
        if not summary or not weights:
            return
        proof = {}
        for name, raw in (("summary", summary), ("weights", weights)):
            path = Path(str(raw)).resolve(strict=True)
            digest = _sha256(path)
            expected = row.get(f"{name}_sha256")
            if expected and expected != digest:
                raise ValueError(f"accepted signal {name} hash changed: {key}: {path}")
            proof[f"{name}_path"] = str(path)
            proof[f"{name}_sha256"] = digest
        summary_payload = json.loads(Path(proof["summary_path"]).read_text(encoding="utf-8"))
        if summary_payload.get("counterfactual_signal_regeneration"):
            provenance = summary_payload.get("counterfactual_open_provenance") or {}
            raw_input = provenance.get("input_path")
            if not raw_input or not provenance.get("input_sha256"):
                raise ValueError(f"accepted counterfactual signal has no open input proof: {key}")
            input_path = Path(str(raw_input)).resolve(strict=True)
            digest = _sha256(input_path)
            if digest != provenance["input_sha256"]:
                raise ValueError(f"accepted signal open input hash changed: {key}: {input_path}")
            proof["open_input_path"] = str(input_path)
            proof["open_input_sha256"] = digest
        previous = artifacts.get(key)
        if previous and any(previous[f"{name}_sha256"] != proof[f"{name}_sha256"]
                            for name in ("summary", "weights")):
            raise ValueError(f"conflicting accepted signal artifacts: {key}")
        artifacts[key] = proof

    for (day, market), proof in _accepted_repair_signal_lineage(
        source_ledger_dir, accepted_repair_manifests
    ).items():
        accept(day, {**proof, "market": market, "signal_id": proof["canonical_signal_id"]})
    from stockagent.live.day_trade_addition import CONTRACT as ADDITION_CONTRACT, evidence_path

    visited: set[Path] = set()
    active: set[Path] = set()

    def read_receipt(path: Path, owner: Path) -> None:
        path = path.resolve(strict=True)
        if path in active:
            raise ValueError(f"cyclic accepted signal receipt: {path}")
        if path in visited:
            return
        active.add(path)
        receipt = json.loads(path.read_text(encoding="utf-8"))
        if receipt.get("contract") == ADDITION_CONTRACT:
            if (receipt.get("simulation_only") is not True
                    or receipt.get("production_order_possible") is not False
                    or receipt.get("old_signal_pins_and_executions_unchanged") is not True):
                raise ValueError(f"invalid additive signal receipt: {path}")
            prior = evidence_path(owner, receipt["prior_rebuild_receipt"])
            component = evidence_path(owner, receipt["new_mode_component"])
            component_receipt = evidence_path(component, "rebuild_receipt.json")
            if json.loads(component_receipt.read_text(encoding="utf-8")).get("contract") == ADDITION_CONTRACT:
                raise ValueError("an addition component must be an independent replay")
            read_receipt(prior, owner)
            read_receipt(component_receipt, component)
            # The retained account snapshot can pin a more recent session than
            # its last historical rebuild; never substitute today's live copy.
            if receipt.get("prior_state"):
                prior_state = json.loads(evidence_path(owner, receipt["prior_state"]).read_text(encoding="utf-8"))
                for market, row in prior_state.get("modes", {}).items():
                    accept(str(row.get("session_date") or ""), {**row, "market": market})
        for session in receipt.get("sessions", []):
            for row in session.get("modes", []):
                accept(str(session["session_date"]), row)
        active.remove(path)
        visited.add(path)

    receipts = [source_ledger_dir / "rebuild_receipt.json"]
    receipts.extend(sorted((source_ledger_dir / "account_receipts").glob("*/rebuild_receipt.json")))
    for path in receipts:
        if path.is_file():
            read_receipt(path, source_ledger_dir)
    state_path = source_ledger_dir / "state.json"
    if state_path.is_file():
        from stockagent.live.paper_mode_snapshot import read_paper_state
        state = read_paper_state(state_path)
        for market, row in state.get("modes", {}).items():
            accept(str(row.get("session_date") or ""), {**row, "market": market})
    return artifacts


def _source_ledger_signal_ids(
    source_ledger_dir: Path,
    *,
    start_date: date,
    end_date: date,
    accepted_repair_manifests: tuple[Path, ...] = (),
    selected_markets: set[str] | None = None,
) -> tuple[dict[tuple[str, str], str], dict[str, Any]]:
    path = source_ledger_dir / "events.jsonl"
    if not path.is_file():
        raise FileNotFoundError(path)
    resolved: dict[tuple[str, str], str] = {}
    lineage = _accepted_repair_signal_lineage(source_ledger_dir, accepted_repair_manifests)
    observed: dict[tuple[str, str], set[str]] = defaultdict(set)
    accepted_repairs = {}
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            try:
                row = json.loads(line)
                recorded_at = datetime.fromisoformat(str(row.get("recorded_at") or ""))
            except (json.JSONDecodeError, ValueError) as exc:
                raise ValueError(f"{path}:{line_number}: invalid event row") from exc
            if row.get("event") != "signal_registered":
                continue
            session_date = recorded_at.date()
            if session_date < start_date or session_date > end_date:
                continue
            market = str(row.get("market") or "")
            if selected_markets is not None and market not in selected_markets:
                continue
            signal_id = str(row.get("signal_id") or "")
            if not market or not signal_id:
                raise ValueError(f"{path}:{line_number}: signal identity is incomplete")
            key = (session_date.isoformat(), market)
            observed[key].add(signal_id)
            repair = lineage.get(key)
            if repair is not None:
                if signal_id not in (repair["original_signal_id"], repair["repair_signal_id"]):
                    raise ValueError(f"{path}:{line_number}: unapproved source signal id for {key}")
                if signal_id == repair["repair_signal_id"] and (
                        row.get("simulation_replay") is not True or row.get("replay_basis") != repair["contract"]):
                    raise ValueError(f"{path}:{line_number}: registration does not match applied repair for {key}")
                resolved[key] = repair["canonical_signal_id"]
                accepted_repairs[key] = repair
                continue
            previous = resolved.get(key)
            if previous is not None and previous != signal_id:
                raise ValueError(
                    f"{path}:{line_number}: conflicting source signal ids for {key}"
                )
            resolved[key] = signal_id
    for key, repair in accepted_repairs.items():
        if observed[key] != {repair["original_signal_id"], repair["repair_signal_id"]}:
            raise ValueError(f"applied repair is not committed in source registrations: {key}")
    return resolved, {
        "path": str(path.resolve()),
        "sha256": _sha256(path),
        "signal_registrations": len(resolved),
        "selected_markets": sorted(selected_markets) if selected_markets is not None else None,
        "accepted_repair_lineage": [{"session_date": key[0], "market": key[1], **proof}
                                    for key, proof in sorted(accepted_repairs.items())],
    }


def _validate_replay_policy_summary(spec: ModeSpec, day: date, summary: Mapping[str, Any]) -> None:
    if (spec.uses_realistic_execution
            and summary.get("day_trade_policy_mask_contract") != "exact_session_eligibility_before_forward_v1"):
        raise RuntimeError(f"{day}/{spec.market}: regenerate isolated signals with exact-session policy mask before v3 replay")


def _retained_or_missing_signal_spec(spec: ModeSpec, day: date, *,
                                     source_signal_ids: Mapping[tuple[str, str], str],
                                     missing_signal_root: Path | None) -> ModeSpec:
    """Supplement genuinely absent decisions, never replace a retained ID."""
    if missing_signal_root is not None and (day.isoformat(), spec.market) not in source_signal_ids:
        return replace(spec, live_output_dir=missing_signal_root.resolve() / spec.market)
    return spec


def _preflight_replay_signals(
    specs: list[ModeSpec], sessions: set[date], *,
    source_signal_ids: Mapping[tuple[str, str], str],
    source_signal_artifacts: Mapping[tuple[str, str], Mapping[str, str]],
    missing_signal_root: Path | None,
) -> dict[str, Any]:
    """Validate the entire selected decision set before any minute replay.

    Freeze discovered artifacts too: the replay must not pick a later same-ID
    generation after preflight. Prices and fills still require their own gates.
    """
    proofs, failures = [], []
    for day in sorted(sessions):
        for spec in specs:
            key = (day.isoformat(), spec.market)
            try:
                _, summary_path, weights_path, summary, _ = _latest_valid_signal(
                    _retained_or_missing_signal_spec(spec, day,
                        source_signal_ids=source_signal_ids, missing_signal_root=missing_signal_root),
                    day, preferred_signal_id=source_signal_ids.get(key),
                    pinned_artifact=source_signal_artifacts.get(key))
                _validate_replay_policy_summary(spec, day, summary)
                signal_id = str(summary.get("signal_id") or "")
                if not signal_id:
                    raise ValueError("selected signal has no identity")
                proof = {"session_date": key[0], "market": key[1], "signal_id": signal_id,
                         "summary_path": str(summary_path.resolve()), "summary_sha256": _sha256(summary_path),
                         "weights_path": str(weights_path.resolve()), "weights_sha256": _sha256(weights_path)}
                if summary.get("counterfactual_signal_regeneration"):
                    provenance = summary["counterfactual_open_provenance"]
                    input_path = Path(provenance["input_path"]).resolve(strict=True)
                    digest = _sha256(input_path)
                    if digest != provenance["input_sha256"]:
                        raise ValueError(f"selected signal open input hash changed: {input_path}")
                    proof.update(open_input_path=str(input_path), open_input_sha256=digest)
                proofs.append(proof)
            except (OSError, ValueError, RuntimeError, KeyError) as exc:
                failures.append({"session_date": key[0], "market": key[1],
                                 "error_type": type(exc).__name__, "error": str(exc)})
    return {"contract": "exact_selected_signal_preflight_v1", "simulation_only": True,
            "production_order_possible": False, "status": "rejected" if failures else "accepted_sources_only",
            "expected_signals": len(sessions) * len(specs), "accepted_signals": len(proofs),
            "artifacts": proofs, "failures": failures,
            "execution_or_minute_coverage_accepted": False}


def _resolve_source_signal_pins(
    source_signal_ids: Mapping[tuple[str, str], str],
    *,
    expected_signal_keys: set[tuple[str, str]],
    known_markets: set[str],
    allowed_unpinned_markets: set[str],
    replacement_signal_markets: set[str],
) -> tuple[dict[tuple[str, str], str], dict[str, Any]]:
    """Keep the old ledger pinned except for explicitly replaced markets.

    Adding a mode and replacing a mode are different migrations.  An add-mode
    exception may discover only keys absent from the source ledger.  A
    replacement deliberately removes the old pins for that stable market ID so
    the replay resolves the newly deployed signal artifacts instead.
    """

    unknown = (allowed_unpinned_markets | replacement_signal_markets) - known_markets
    if unknown:
        raise ValueError(f"signal pin exceptions name unknown modes: {sorted(unknown)}")
    overlap = allowed_unpinned_markets & replacement_signal_markets
    if overlap:
        raise ValueError(
            f"a market cannot be both added and replaced: {sorted(overlap)}"
        )

    pins = dict(source_signal_ids)
    replacement_keys = {
        key for key in expected_signal_keys if key[1] in replacement_signal_markets
    }
    replaced_pinned_keys = replacement_keys & set(pins)
    for key in replacement_keys:
        pins.pop(key, None)

    missing_signal_keys = sorted(expected_signal_keys - set(pins))
    discoverable_markets = allowed_unpinned_markets | replacement_signal_markets
    disallowed_missing = [
        key for key in missing_signal_keys if key[1] not in discoverable_markets
    ]
    if disallowed_missing:
        raise ValueError(
            "source ledger is missing replay signal identities: "
            f"{disallowed_missing[:20]}"
        )
    return pins, {
        "allowed_unpinned_markets": sorted(allowed_unpinned_markets),
        "replacement_signal_markets": sorted(replacement_signal_markets),
        "replaced_pinned_signal_keys": len(replaced_pinned_keys),
        "discovered_signal_keys": len(missing_signal_keys),
        "pinned_signal_keys": len(expected_signal_keys) - len(missing_signal_keys),
    }


def _load_retained_historical_entry_books(
    *,
    historical_book_root: Path,
    trading_date: date,
    allow_missing: bool = False,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    path = historical_book_root / f"{trading_date.isoformat()}.parquet"
    if not path.is_file():
        receipt_path = historical_book_root / f"{trading_date.isoformat()}.json"
        if receipt_path.is_file():
            payload = json.loads(receipt_path.read_text(encoding="utf-8"))
            legacy_tick_receipt = (
                isinstance(payload, dict)
                and payload.get("schema_version") == 1
                and payload.get("execution_price_contract")
                == "right_labelled_09_01_minute_vwap_from_09_00_00_to_09_00_59_ticks"
            )
            current_minute_receipt = (
                isinstance(payload, dict)
                and (payload.get("schema_version") == 2 or (
                    payload.get("schema_version") == 3
                    and payload.get("query_contract") == "bounded_incremental_per_mode_source_queries_v3"
                ))
                and payload.get("execution_price_contract")
                == "source_backed_right_labelled_09_01_minute_price_vwap_else_kbar_close"
            )
            if (
                not isinstance(payload, dict)
                or not (legacy_tick_receipt or current_minute_receipt)
                or payload.get("session_date") != trading_date.isoformat()
                or payload.get("simulation_only") is not True
                or payload.get("production_order_possible") is not False
                or not isinstance(payload.get("prices"), dict)
            ):
                raise ValueError(f"invalid retained 09:01 price receipt: {receipt_path}")
            if legacy_tick_receipt:
                for symbol, row in payload["prices"].items():
                    try:
                        quote_at = datetime.fromisoformat(str(row["quote_at"]))
                        first_tick = datetime.fromisoformat(str(row["source_window_start"]))
                        last_tick = datetime.fromisoformat(str(row["source_window_end"]))
                        valid_clocks = (
                            all(value.utcoffset() is not None for value in (
                                quote_at, first_tick, last_tick
                            ))
                            and quote_at.astimezone(TAIPEI).date() == trading_date
                            and quote_at.astimezone(TAIPEI).time().replace(tzinfo=None)
                            == time(9, 1)
                            and all(
                                value.astimezone(TAIPEI).date() == trading_date
                                and value.astimezone(TAIPEI).hour == 9
                                and value.astimezone(TAIPEI).minute == 0
                                for value in (first_tick, last_tick)
                            )
                            and first_tick <= last_tick
                        )
                        valid_row = (
                            isinstance(row, dict)
                            and row.get("symbol") == symbol
                            and row.get("source")
                            == "shioaji:historical_ticks_0900_090059_vwap_right_label_0901"
                            and _finite(row.get("execution_price_0901")) is not None
                            and _finite(row.get("tick_volume_units_0901")) is not None
                            and int(row.get("tick_count_0901") or 0) > 0
                            and valid_clocks
                        )
                    except (KeyError, TypeError, ValueError, OverflowError):
                        valid_row = False
                    if not valid_row:
                        raise ValueError(
                            f"invalid legacy 09:01 tick receipt row: {receipt_path}:{symbol}"
                        )
            books = {
                str(symbol): {
                    **dict(row),
                    **({"observed_volume_unit_0901": "board_lots",
                        "execution_price_0901_method": "minute_vwap"}
                       if legacy_tick_receipt else {}),
                }
                for symbol, row in payload["prices"].items()
                if isinstance(row, dict)
                and str(symbol)
                and str(row.get("symbol") or "") == str(symbol)
            }
            return books, {
                "source": (
                    "retained_legacy_tick_0901_price_receipt"
                    if legacy_tick_receipt else "retained_missed_opening_0901_price_receipt"
                ),
                "source_path": str(receipt_path.resolve()),
                "source_sha256": _sha256(receipt_path),
                "source_rows": len(books),
                "query_receipt": (
                    dict(payload.get("query_receipt") or {})
                    if current_minute_receipt
                    else {}
                ),
                "additional_shioaji_requests": 0,
            }
        if allow_missing:
            return {}, {
                "source": "retained_historical_entry_book_missing",
                "source_path": str(path.resolve()),
                "source_rows": 0,
                "source_missing": True,
                "additional_shioaji_requests": 0,
                "fallback_authorized": True,
            }
        raise FileNotFoundError(path)
    frame = pl.read_parquet(path)
    if "symbol" not in frame.columns:
        raise ValueError(f"{path} missing symbol column")
    books = {
        str(row["symbol"]): row
        for row in frame.to_dicts()
        if str(row.get("symbol") or "")
    }
    return books, {
        "source": "retained_historical_entry_book",
        "source_path": str(path.resolve()),
        "source_sha256": _sha256(path),
        "source_rows": frame.height,
        "additional_shioaji_requests": 0,
    }


def _local_0901_vwap_rows(
    *,
    minute_roots: tuple[Path, ...],
    symbols: list[str],
    trading_date: date,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Resolve source-backed 09:01 minute prices locally before Shioaji."""
    return load_local_stock_0901_vwaps(
        minute_roots,
        symbols,
        trading_date=trading_date,
    )


def _may_rebuild_missing_retained_book_locally(
    *,
    minute_price_at_0901: bool,
    allow_adverse_tick_fallback: bool,
    paper_market_at_best: bool,
) -> bool:
    """A retained cache may legitimately predate the newest completed session."""
    return bool(
        minute_price_at_0901
        or allow_adverse_tick_fallback
        or paper_market_at_best
    )


def _verified_no_trade_through_0901(
    *,
    requested_symbols: set[str],
    books: Mapping[str, Mapping[str, Any]],
    query_receipt: Mapping[str, Any],
) -> set[str]:
    """Return symbols whose complete query proves no positive 09:01 print.

    Shioaji may return a synthetic-looking 09:01 KBar close with zero volume
    and no session open even when the first real trade occurs later.  That row
    proves only that the opening minute had no trade: it may preserve a carried
    position's prior mark for causal NAV, but it is never executable liquidity.
    """

    attempted = {
        str(symbol)
        for symbol in (query_receipt.get("attempted_symbols") or ())
        if str(symbol)
    }
    complete_query = bool(
        attempted
        and not query_receipt.get("error_counts")
        and not int(query_receipt.get("unqueried_symbols") or 0)
        and not bool(query_receipt.get("stopped_for_traffic"))
        and not bool(query_receipt.get("source_settling"))
        and not bool(query_receipt.get("query_failed"))
    )
    if not complete_query:
        return set()
    def explicitly_zero(value: object) -> bool:
        if value is None or isinstance(value, bool):
            return False
        try:
            number = float(value)
        except (TypeError, ValueError):
            return False
        return math.isfinite(number) and number == 0.0

    zero_volume_kbar_no_trade = {
        symbol
        for symbol, row in books.items()
        if str(row.get("source") or "").startswith(
            "shioaji:historical_kbar_0901_"
        )
        and str(row.get("execution_price_0901_method") or "")
        == "minute_close"
        and str(row.get("observed_volume_unit_0901") or "") == "shares"
        and explicitly_zero(row.get("tick_volume_units_0901"))
        and _finite(row.get("session_open_price_0900")) is None
    }
    # An empty response can mean a contract, entitlement or source gap; it is
    # not evidence that the exchange had no trade.
    return requested_symbols & zero_volume_kbar_no_trade & attempted


def _verified_local_0901_observations(
    *, books: Mapping[str, Mapping[str, Any]], trading_date: date,
) -> tuple[dict[str, float], set[str]]:
    """Read receipt-verified Shioaji first-minute opens and zero-volume rows.

    Unreceipted partitions, missing volume, empty responses and ambiguous bars
    remain unknown. Check the file again after reading to detect concurrent
    mutation; never equate a cached close with an exchange fill.
    """
    from downloader.download_shioaji_tw_minute_kbars import minute_receipt_valid

    first_trades: dict[str, float] = {}
    no_trades: set[str] = set()
    prefixes = ("local_minute_parquet_0901_minute_close:",
                "local_minute_parquet_0901_minute_vwap:")
    for symbol, book in books.items():
        source = str(book.get("source") or "")
        prefix = next((item for item in prefixes if source.startswith(item)), None)
        if prefix is None or book.get("observed_volume_known_0901") is not True:
            continue
        path = Path(source[len(prefix):])
        receipt_path = path.with_suffix(".receipt.json")
        try:
            start_text, end_text = path.stem.split("_")
            start, end = date.fromisoformat(start_text), date.fromisoformat(end_text)
            if path.parent.name != symbol or not start <= trading_date <= end:
                continue
            payload = json.loads(receipt_path.read_text(encoding="utf-8"))
            def valid() -> bool:
                return minute_receipt_valid(
                    receipt_path, symbol=symbol, start=start, end=end,
                    required_dates={trading_date},
                )
            if (payload.get("status") != "ok"
                    or payload.get("query_performed") is not True
                    or Path(str((payload.get("output_receipt") or {}).get("path") or "")).resolve() != path.resolve()
                    or not valid()):
                continue
            frame = pl.read_parquet(path)
            if not {"ts", "symbol", "Volume", "volume_shares"}.issubset(frame.columns):
                continue
            stamp = pl.col("ts")
            if isinstance(frame.schema["ts"], pl.Datetime) and frame.schema["ts"].time_zone:
                stamp = stamp.dt.convert_time_zone("Asia/Taipei").dt.replace_time_zone(None)
            rows = frame.filter(
                (pl.col("symbol") == symbol)
                & (stamp.cast(pl.Datetime("us")) == datetime.combine(trading_date, time(9, 1)))
            )
            if rows.height != 1:
                continue
            row = rows.row(0, named=True)
            if not valid():
                continue
            if (row.get("Volume") == 0.0 and row.get("volume_shares") == 0.0
                    and row.get("volume_unit_proof") == "zero_trade"
                    and row.get("Close") == book.get("execution_price_0901")
                    and book.get("session_open_price_0900") is None):
                no_trades.add(symbol)
            elif (_finite(row.get("Volume")) is not None
                  and _finite(row.get("volume_shares")) is not None
                  and row.get("volume_shares") == book.get("tick_volume_units_0901")
                  and (opening := _finite(row.get("Open"))) is not None
                  and opening == _finite(book.get("session_open_price_0900"))):
                first_trades[symbol] = opening
        except (OSError, ValueError, TypeError, KeyError, pl.exceptions.PolarsError):
            continue
    return first_trades, no_trades


def _verified_local_no_trade_through_0901(
    *, books: Mapping[str, Mapping[str, Any]], trading_date: date,
) -> set[str]:
    return _verified_local_0901_observations(books=books, trading_date=trading_date)[1]


def _retained_missed_opening_0901_rows(
    *,
    source_ledger_dir: Path | None,
    symbols: list[str],
    trading_date: date,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Use the source ledger's dated receipt only for still-missing local bars."""

    root = (
        source_ledger_dir / "missed_opening_0901_prices"
        if source_ledger_dir is not None else None
    )
    if root is None or not (root / f"{trading_date.isoformat()}.json").is_file():
        return {}, {
            "source": "retained_0901_price_receipt_absent",
            "requested_symbols": len(symbols),
            "resolved_symbols": 0,
            "additional_shioaji_requests": 0,
        }
    books, receipt = _load_retained_historical_entry_books(
        historical_book_root=root,
        trading_date=trading_date,
    )
    requested = set(symbols)
    selected = {symbol: row for symbol, row in books.items() if symbol in requested}
    query_receipt = dict(receipt.get("query_receipt") or {})
    verified_no_trade = sorted(
        _verified_no_trade_through_0901(
            requested_symbols=requested,
            books=selected,
            query_receipt=query_receipt,
        )
    )
    return selected, {
        **receipt,
        "requested_symbols": len(requested),
        "resolved_symbols": len(selected),
        "verified_no_trade_through_0901_symbols": verified_no_trade,
    }


def _load_price_limits(path: Path) -> dict[str, dict[str, Any]]:
    required = {
        "symbol",
        "reference_price",
        "upper_limit_price",
        "lower_limit_price",
    }
    frame = pl.read_parquet(path)
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"{path} missing price-limit columns: {sorted(missing)}")
    return {
        str(row["symbol"]): row for row in frame.select(sorted(required)).to_dicts()
    }


def _materialize_exact_session_rules(
    *,
    source_root: Path,
    destination_root: Path,
    trading_date: date,
) -> dict[str, dict[str, Any]]:
    """Restore exact-session eligibility parquet from retained official raw JSON."""

    provenance: dict[str, dict[str, Any]] = {}
    destination_root.mkdir(parents=True, exist_ok=True)
    for dataset in (
        "twse_day_trade_eligibility",
        "tpex_day_trade_eligibility",
    ):
        raw_path = source_root / "raw" / dataset / f"{trading_date.isoformat()}.json"
        if not raw_path.is_file():
            raise FileNotFoundError(
                f"retained official exact-session rule is missing: {raw_path}"
            )
        raw = raw_path.read_bytes()
        frame, _suffix = _parse_historical_response_content(
            DEFAULT_DATASETS[dataset],
            trading_date,
            raw,
            _retained_rule_response_kind(dataset, raw),
        )
        destination = destination_root / f"{dataset}.parquet"
        frame.write_parquet(destination)
        provenance[dataset] = {
            "raw_path": str(raw_path),
            "raw_sha256": hashlib.sha256(raw).hexdigest(),
            "normalized_path": str(destination),
            "normalized_sha256": _sha256(destination),
            "rows": frame.height,
        }
    return provenance


def _entry_quotes(
    rows: list[dict[str, Any]],
    limits: Mapping[str, Mapping[str, Any]],
    *,
    quote_at: datetime,
    spec: ModeSpec,
    canonical_open_by_symbol: Mapping[str, float],
    canonical_open_source: str,
    historical_books: Mapping[str, Mapping[str, Any]] | None = None,
    official_no_trade_symbols: set[str] | None = None,
    observed_no_trade_through_0901_symbols: set[str] | None = None,
    official_open_fallback_evidence: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    if spec.entry_fill_policy == ENTRY_FILL_POLICY_CAUSAL_BOOK:
        raise RuntimeError(
            "open-only replay has no received best bid/ask or displayed depth; "
            "refusing to fabricate an execution book for causal_best_quote"
        )
    historical_books = historical_books or {}
    quotes: dict[str, dict[str, Any]] = {}
    potential_whole_lot_rows = 0
    official_open_covered_rows = 0
    exact_best_quote_rows = 0
    adverse_tick_fallback_rows = 0
    exact_best_quote_symbols: list[str] = []
    adverse_tick_fallback_symbols: list[str] = []
    observed_0901_price_symbols: list[str] = []
    open_fallback_symbols: list[str] = []
    observed_0901_price_method_counts: dict[str, int] = {}
    missing_official_open_symbols: list[str] = []
    official_open_mismatches: list[dict[str, Any]] = []
    for row in rows:
        symbol = str(row.get("symbol") or "")
        if not symbol:
            continue
        try:
            recorded_signal_open = float(row.get("open_price"))
        except (TypeError, ValueError):
            recorded_signal_open = math.nan
        try:
            opening_price = float(canonical_open_by_symbol.get(symbol, math.nan))
        except (TypeError, ValueError):
            opening_price = math.nan
        target_weight = abs(float(row.get("target_weight") or 0.0))
        side = (
            "long"
            if float(row.get("target_weight") or 0.0) > 0.0
            else "short"
            if float(row.get("target_weight") or 0.0) < 0.0
            else "flat"
        )
        potentially_executable = (
            math.isfinite(opening_price)
            and opening_price > 0.0
            and target_weight * float(spec.initial_capital_twd) / opening_price
            >= int(spec.lot_size)
        )
        if potentially_executable:
            potential_whole_lot_rows += 1
        if potentially_executable:
            if not (math.isfinite(opening_price) and opening_price > 0.0):
                missing_official_open_symbols.append(symbol)
            else:
                official_open_covered_rows += 1
                if not math.isclose(
                    recorded_signal_open,
                    opening_price,
                    rel_tol=0.0,
                    abs_tol=1e-9,
                ):
                    official_open_mismatches.append(
                        {
                            "symbol": symbol,
                            "recorded_signal_open": recorded_signal_open,
                            "canonical_session_open": opening_price,
                        }
                    )
        evidence = limits.get(symbol) or {}
        serialized_open = (
            opening_price
            if math.isfinite(opening_price) and opening_price > 0.0
            else None
        )
        book = historical_books.get(symbol) or {}
        is_0901_vwap_policy = (
            spec.entry_fill_policy == ENTRY_FILL_POLICY_0901_MINUTE_PRICE
        )
        transaction_price_key = "ask" if side == "long" else "bid"
        transaction_volume_key = "ask_volume" if side == "long" else "bid_volume"
        source_quote_at_key = "ask_quote_at" if side == "long" else "bid_quote_at"
        try:
            transaction_price = float(book.get(transaction_price_key))
            transaction_volume = float(book.get(transaction_volume_key))
        except (TypeError, ValueError):
            transaction_price = math.nan
            transaction_volume = math.nan
        has_required_best_quote = bool(
            potentially_executable
            and math.isfinite(transaction_price)
            and transaction_price > 0.0
            and math.isfinite(transaction_volume)
            and transaction_volume > 0.0
        )
        try:
            execution_price_0901 = float(book.get("execution_price_0901"))
        except (TypeError, ValueError):
            execution_price_0901 = math.nan
        has_0901_price = bool(
            math.isfinite(execution_price_0901)
            and execution_price_0901 > 0.0
        )
        observed_lots = observed_0901_minute_volume_lots(book, lot_size=spec.lot_size)
        raw_volume = book.get("tick_volume_units_0901")
        # A reported zero/invalid source volume is not an absent observation.
        # Do not use the fallback to overturn known no-trade or malformed data.
        invalid_or_zero_volume = raw_volume is not None and _finite(raw_volume) is None
        fallback_evidence = (official_open_fallback_evidence or {}).get(symbol)
        use_open_fallback = bool(
            spec.historical_open_price_fallback and is_0901_vwap_policy
            and (not has_0901_price or observed_lots <= 0)
            and not invalid_or_zero_volume
            and symbol not in (official_no_trade_symbols or set())
            and symbol not in (observed_no_trade_through_0901_symbols or set())
            and isinstance(fallback_evidence, Mapping)
            and serialized_open is not None
            and fallback_evidence.get("session_date") == quote_at.date().isoformat()
            and fallback_evidence.get("symbol") == symbol
            and _finite(fallback_evidence.get("price")) == serialized_open
        )
        if use_open_fallback:
            open_fallback_symbols.append(symbol)
        use_adverse_tick_fallback = bool(
            potentially_executable
            and spec.entry_fill_policy
            in {
                ENTRY_FILL_POLICY_CAUSAL_BOOK_ELSE_OPEN_TICK,
                ENTRY_FILL_POLICY_MARKET_AT_BEST_ELSE_OPEN_TICK,
            }
            and not has_required_best_quote
        )
        if has_required_best_quote:
            exact_best_quote_rows += 1
            exact_best_quote_symbols.append(symbol)
        elif use_adverse_tick_fallback:
            adverse_tick_fallback_rows += 1
            adverse_tick_fallback_symbols.append(symbol)
        execution_price_0901_method = str(
            book.get("execution_price_0901_method") or "minute_vwap"
        )
        if is_0901_vwap_policy and has_0901_price:
            observed_0901_price_symbols.append(symbol)
            observed_0901_price_method_counts[execution_price_0901_method] = (
                observed_0901_price_method_counts.get(
                    execution_price_0901_method, 0
                )
                + 1
            )
        source_quote_at = book.get(source_quote_at_key) or book.get("quote_at")
        entry_price_source = (
            "official_daily_session_open_assumed_for_0901"
            if use_open_fallback else
            str(book.get("source") or "observed_right_labelled_09_01_minute_price")
            if is_0901_vwap_policy and has_0901_price
            else "missing_observed_09_01_minute_price"
            if is_0901_vwap_policy
            else
            f"shioaji:historical_stock_tick_best_{transaction_price_key}"
            if has_required_best_quote
            else "official_daily_session_open:adverse_one_legal_tick_fallback"
            if use_adverse_tick_fallback
            else canonical_open_source
        )
        quotes[symbol] = {
            "symbol": symbol,
            "open": serialized_open,
            "last": (
                execution_price_0901
                if is_0901_vwap_policy and has_0901_price
                else book.get("last") or serialized_open
            ),
            "bid": book.get("bid") if has_required_best_quote else None,
            "ask": book.get("ask") if has_required_best_quote else None,
            "bid_volume": (book.get("bid_volume") if has_required_best_quote else None),
            "ask_volume": (book.get("ask_volume") if has_required_best_quote else None),
            "minute_volume_lots": (
                observed_lots
                if is_0901_vwap_policy else book.get("minute_volume_lots")
            ),
            "execution_price_0901": (
                execution_price_0901 if has_0901_price else None
            ),
            "historical_minute_valuation": is_0901_vwap_policy,
            "valuation_price_0901": book.get("valuation_price_0901"),
            "execution_price_0901_method": (
                "official_open_fallback_assumption" if use_open_fallback
                else execution_price_0901_method if has_0901_price else None
            ),
            "historical_open_fallback_evidence": dict(fallback_evidence) if use_open_fallback else None,
            "upper_limit": evidence.get("upper_limit_price"),
            "lower_limit": evidence.get("lower_limit_price"),
            "reference_price": evidence.get("reference_price"),
            "official_session_no_trade_print": bool(
                official_no_trade_symbols and symbol in official_no_trade_symbols
            ),
            "opening_no_trade_print_through_0901": bool(
                observed_no_trade_through_0901_symbols
                and symbol in observed_no_trade_through_0901_symbols
            ),
            # The 09:01 ledger clock is a simulation convention, not evidence
            # that a quote or trade was actually observed at that time.
            "quote_at": None if use_open_fallback else quote_at.isoformat(timespec="seconds"),
            "historical_source_quote_at": (
                None if use_open_fallback else book.get("source_window_end")
                if is_0901_vwap_policy
                else source_quote_at
            ),
            "source": (
                str(book.get("source") or "observed_right_labelled_09_01_minute_price")
                if is_0901_vwap_policy and has_0901_price
                else "missing_observed_09_01_minute_price"
                if is_0901_vwap_policy
                else
                "shioaji:historical_stock_tick_best_quote"
                if has_required_best_quote
                else "synthetic:adverse_open_tick_fallback"
                if use_adverse_tick_fallback
                else canonical_open_source
            ),
            "entry_price_source": entry_price_source,
            "entry_price_is_synthetic_fallback": use_adverse_tick_fallback,
        }
    nonzero_target_symbols = {
        str(row.get("symbol") or "")
        for row in rows
        if str(row.get("symbol") or "")
        and abs(float(row.get("target_weight") or 0.0)) > 0.0
    }
    observed_0901_price_symbol_set = set(observed_0901_price_symbols)
    return quotes, {
        "potential_whole_lot_rows": potential_whole_lot_rows,
        "official_open_covered_rows": official_open_covered_rows,
        "missing_official_open_symbols": sorted(missing_official_open_symbols),
        "official_open_mismatches": official_open_mismatches,
        "canonical_open_source": canonical_open_source,
        "exact_best_quote_rows": exact_best_quote_rows,
        "exact_best_quote_symbols": sorted(set(exact_best_quote_symbols)),
        "adverse_tick_fallback_rows": adverse_tick_fallback_rows,
        "adverse_tick_fallback_symbols": sorted(set(adverse_tick_fallback_symbols)),
        "observed_0901_price_rows": len(observed_0901_price_symbols),
        "observed_0901_price_symbols": sorted(observed_0901_price_symbol_set),
        "official_open_fallback_symbols": sorted(set(open_fallback_symbols)),
        "observed_0901_price_method_counts": observed_0901_price_method_counts,
        "missing_0901_price_symbols": sorted(
            nonzero_target_symbols - observed_0901_price_symbol_set
        ),
        "observed_no_trade_through_0901_symbols": sorted(
            observed_no_trade_through_0901_symbols or set()
        ),
        # Compatibility aliases for older receipt readers. These now mean any
        # source-backed 09:01 minute price, not exclusively a tick VWAP.
        "observed_0901_vwap_rows": len(observed_0901_price_symbols),
        "observed_0901_vwap_symbols": sorted(observed_0901_price_symbol_set),
        "missing_0901_vwap_symbols": sorted(
            nonzero_target_symbols - observed_0901_price_symbol_set
        ),
    }


def _canonicalize_signal_rows_for_replay(
    rows: list[dict[str, Any]],
    canonical_open_by_symbol: Mapping[str, float],
) -> list[dict[str, Any]]:
    """Prevent the executor from falling back to a non-canonical signal open."""

    canonicalized: list[dict[str, Any]] = []
    for source_row in rows:
        row = dict(source_row)
        symbol = str(row.get("symbol") or "")
        row["source_signal_open_price"] = row.get("open_price")
        opening = canonical_open_by_symbol.get(symbol)
        row["open_price"] = (
            float(opening)
            if opening is not None
            and math.isfinite(float(opening))
            and float(opening) > 0.0
            else None
        )
        canonicalized.append(row)
    return canonicalized


def _known_delisting_last_session_liquidations(
    tw_public_dir: Path,
    *,
    official_sessions: set[date],
) -> tuple[dict[date, dict[str, dict[str, Any]]], dict[str, Any]]:
    """Resolve causal lifecycle exits from official notices and entitlements.

    A delisting row is usable only when the announcement was public no later
    than the last exchange session before delisting.  Cancellation, technical
    share replacement and emerging-to-listed transitions are excluded.  This
    does not invent a post-delisting cash value: it merely makes the frozen
    execution target zero while a sourced market price can still exist.
    """

    path = tw_public_dir / "tw_delisting_short_sale_announcements.parquet"
    entitlement_path = (
        tw_public_dir
        / "execution_actions"
        / "tw_corporate_action_entitlements.parquet"
    )
    if not path.is_file():
        return {}, {
            "status": "unavailable",
            "path": str(path),
            "policy": "no_lifecycle_override_without_official_notice_source",
        }
    sessions = sorted(official_sessions)
    by_session: dict[date, dict[str, dict[str, Any]]] = {}
    accepted = 0
    for row in pl.read_parquet(path).iter_rows(named=True):
        try:
            announced = date.fromisoformat(str(row.get("announcement_date") or ""))
            delisting = date.fromisoformat(str(row.get("delisting_date") or ""))
        except ValueError:
            continue
        if (
            bool(row.get("delisting_cancelled"))
            or bool(row.get("technical_share_replacement"))
            or bool(row.get("emerging_to_listed_transition"))
        ):
            continue
        prior_sessions = [session for session in sessions if session < delisting]
        if not prior_sessions:
            continue
        last_session = prior_sessions[-1]
        if announced > last_session:
            continue
        symbols = re.findall(r"(?<![0-9A-Z])[0-9]{4,6}[A-Z]?(?![0-9A-Z])", str(row.get("symbols") or ""))
        for symbol in symbols:
            by_session.setdefault(last_session, {})[symbol] = {
                "symbol": symbol,
                "announcement_date": announced.isoformat(),
                "last_trading_session": last_session.isoformat(),
                "delisting_date": delisting.isoformat(),
                "short_cover_deadline": row.get("short_cover_deadline"),
                "market": row.get("market"),
                "document_number": row.get("document_number"),
                "source_url": row.get("source_url"),
                "source_kind": "official_delisting_notice",
                "policy": "force_zero_while_source_backed_market_execution_remains_possible",
            }
            accepted += 1
    avoided_entitlements = 0
    if entitlement_path.is_file():
        for row in pl.read_parquet(entitlement_path).iter_rows(named=True):
            if str(row.get("handling") or "") != "avoid":
                continue
            try:
                announced = date.fromisoformat(
                    str(row.get("announcement_date") or "")
                )
                ex_date = date.fromisoformat(str(row.get("date") or ""))
            except ValueError:
                continue
            symbol = str(row.get("symbol") or "")
            if not symbol or announced > ex_date:
                continue
            for session in sessions:
                if not announced <= session <= ex_date:
                    continue
                by_session.setdefault(session, {}).setdefault(
                    symbol,
                    {
                        "symbol": symbol,
                        "announcement_date": announced.isoformat(),
                        "last_trading_session": None,
                        "delisting_date": None,
                        "corporate_action_ex_date": ex_date.isoformat(),
                        "corporate_action_handling_reason": row.get(
                            "handling_reason"
                        ),
                        "market": row.get("market"),
                        "document_number": None,
                        "source_url": row.get("mops_source_url")
                        or row.get("source_url"),
                        "source_kind": "official_noncash_corporate_action",
                        "policy": (
                            "force_zero_from_public_announcement_through_exdate_"
                            "when_physical_delivery_is_not_executable"
                        ),
                    },
                )
            avoided_entitlements += 1
    return by_session, {
        "status": "ready",
        "path": str(path.resolve()),
        "sha256": _sha256(path),
        "accepted_symbol_notices": accepted,
        "entitlement_path": (
            str(entitlement_path.resolve()) if entitlement_path.is_file() else None
        ),
        "entitlement_sha256": (
            _sha256(entitlement_path) if entitlement_path.is_file() else None
        ),
        "avoided_noncash_entitlements": avoided_entitlements,
        "affected_sessions": len(by_session),
        "causality": (
            "announcement_date_not_after_forced_zero_session; no delivery date "
            "or entitlement amount is inferred"
        ),
    }


def _apply_lifecycle_zero_targets(
    rows: list[dict[str, Any]],
    notices: Mapping[str, Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return copied signal rows with known terminal securities forced flat."""

    output: list[dict[str, Any]] = []
    applied: list[dict[str, Any]] = []
    for source in rows:
        row = dict(source)
        symbol = str(row.get("symbol") or "")
        notice = notices.get(symbol)
        if notice is not None and abs(float(row.get("target_weight") or 0.0)) > 0:
            applied.append(
                {
                    **dict(notice),
                    "model_target_weight": float(row.get("target_weight") or 0.0),
                    "execution_target_weight": 0.0,
                }
            )
            row["target_weight"] = 0.0
            row["execution_lifecycle_override"] = dict(notice)
        output.append(row)
    return output, applied


def _historical_book_request_symbols(
    prepared_modes: list[
        tuple[
            ModeSpec,
            datetime,
            Path,
            Path,
            dict[str, Any],
            list[dict[str, Any]],
            Mapping[str, Any],
            Mapping[str, Any],
        ]
    ],
    canonical_open_by_symbol: Mapping[str, float],
) -> list[str]:
    """Return only rows that can reach an opening whole-lot order."""

    symbols: set[str] = set()
    for (
        spec,
        _generated,
        _summary_path,
        _weights_path,
        _summary,
        rows,
        eligibility,
        _coverage,
    ) in prepared_modes:
        for row in rows:
            symbol = str(row.get("symbol") or "")
            if not symbol:
                continue
            try:
                weight = float(row.get("target_weight") or 0.0)
                opening_price = float(canonical_open_by_symbol.get(symbol, math.nan))
            except (TypeError, ValueError):
                continue
            evidence = eligibility.get(symbol)
            if (
                weight == 0.0
                or not bool(row.get("tradable"))
                or (weight > 0.0 and not bool(row.get("can_buy")))
                or (weight < 0.0 and not bool(row.get("can_sell")))
                or evidence is None
                or not bool(evidence.covered)
                or not bool(evidence.eligible)
                or (weight < 0.0 and not bool(evidence.short_open))
                or not math.isfinite(opening_price)
                or opening_price <= 0.0
            ):
                continue
            requested_shares = int(
                math.floor(
                    abs(weight)
                    * float(spec.initial_capital_twd)
                    / opening_price
                    / int(spec.lot_size)
                )
            ) * int(spec.lot_size)
            if requested_shares > 0:
                symbols.add(symbol)
    return sorted(symbols)


def _persist_historical_entry_books(
    *,
    state_dir: Path,
    trading_date: date,
    books: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    path = state_dir / "replay_entry_books" / f"{trading_date.isoformat()}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = {
        "symbol": pl.String,
        "bid": pl.Float64,
        "ask": pl.Float64,
        "bid_volume": pl.Float64,
        "ask_volume": pl.Float64,
        "bid_quote_at": pl.String,
        "ask_quote_at": pl.String,
        "bid_timestamp_ns": pl.Int64,
        "ask_timestamp_ns": pl.Int64,
        "bid_source_row_index": pl.Int64,
        "ask_source_row_index": pl.Int64,
        "last": pl.Float64,
        "execution_price_0901": pl.Float64,
        "execution_price_0901_method": pl.String,
        "observed_volume_unit_0901": pl.String,
        "observed_volume_known_0901": pl.Boolean,
        "valuation_price_0901": pl.Float64,
        "session_open_price_0900": pl.Float64,
        "session_open_price_source": pl.String,
        "tick_volume_units_0901": pl.Float64,
        "tick_count_0901": pl.Int64,
        "source_window_start": pl.String,
        "source_window_end": pl.String,
        "quote_at": pl.String,
        "source": pl.String,
    }
    normalized = [
        {column: row.get(column) for column in schema}
        for _symbol, row in sorted(books.items())
    ]
    pl.DataFrame(normalized, schema=schema).write_parquet(path)
    return {
        "path": str(path),
        "sha256": _sha256(path),
        "rows": len(normalized),
    }


@lru_cache(maxsize=None)
def _official_aggregate_daily_rows(
    twse_path: Path,
    tpex_path: Path,
    trading_date: date,
) -> dict[str, dict[str, Any]]:
    """Load one official session from the venue aggregates as a lag fallback."""

    return _official_aggregate_daily_rows_batch(twse_path, tpex_path, (trading_date,))[trading_date]


def _official_aggregate_daily_rows_batch(
    twse_path: Path,
    tpex_path: Path,
    trading_dates: Iterable[date],
) -> dict[date, dict[str, dict[str, Any]]]:
    """Read a bounded set of exact sessions without rescanning per session.

    Missing sessions, null prices and zero-volume rows keep their original
    meaning; this reader does not synthesize either an open or an execution.
    """

    dates_by_text = {day.isoformat(): day for day in trading_dates}
    rows_by_date: dict[date, dict[str, dict[str, Any]]] = {
        day: {} for day in dates_by_text.values()
    }
    if not dates_by_text:
        return rows_by_date

    def _price(column: str, alias: str) -> pl.Expr:
        return (
            pl.col(column)
            .cast(pl.String)
            .str.strip_chars()
            .str.replace_all(",", "")
            .cast(pl.Float64, strict=False)
            .alias(alias)
        )

    frames: list[pl.DataFrame] = []
    sources = (
        (
            twse_path,
            "證券代號",
            {"open": "開盤價", "max": "最高價", "min": "最低價", "close": "收盤價"},
            "twse_daily_ohlcv",
        ),
        (
            tpex_path,
            "代號",
            {"open": "開盤", "max": "最高", "min": "最低", "close": "收盤"},
            "tpex_daily_ohlcv",
        ),
    )
    for path, symbol_column, price_columns, source in sources:
        if not source_exists(path):
            continue
        lazy = source_pl.scan_parquet(path)
        volume_expr = (_price("成交股數", "volume_shares")
                       if "成交股數" in lazy.collect_schema()
                       else pl.lit(None, dtype=pl.Float64).alias("volume_shares"))
        frame = (
            lazy
            .filter(pl.col("date").cast(pl.String).is_in(list(dates_by_text)))
            .select(
                pl.col("date").cast(pl.String).alias("_official_date"),
                pl.col(symbol_column).cast(pl.String).str.strip_chars().alias("symbol"),
                *(
                    _price(source_column, target_column)
                    for target_column, source_column in price_columns.items()
                ),
                volume_expr,
                pl.lit(source).alias("_official_source"),
            )
            .collect(engine="streaming")
        )
        if not frame.is_empty():
            frames.append(frame)
    if not frames:
        return rows_by_date

    for row in pl.concat(frames, how="vertical").iter_rows(named=True):
        trading_date = dates_by_text[row["_official_date"]]
        rows = rows_by_date[trading_date]
        symbol = str(row.get("symbol") or "")
        if not symbol:
            continue
        if symbol in rows:
            raise ValueError(
                f"duplicate official aggregate daily row for {symbol} on {trading_date}"
            )
        rows[symbol] = {
            "date": trading_date,
            "open": row.get("open"),
            "max": row.get("max"),
            "min": row.get("min"),
            "close": row.get("close"),
            "volume_shares": row.get("volume_shares"),
            "_official_source": row.get("_official_source"),
        }
    return rows_by_date


@lru_cache(maxsize=None)
def _official_daily_row(
    parquet_root: Path,
    symbol: str,
    trading_date: date,
    twse_daily_ohlcv_path: Path = DEFAULT_TWSE_DAILY_OHLCV_PATH,
    tpex_daily_ohlcv_path: Path = DEFAULT_TPEX_DAILY_OHLCV_PATH,
) -> dict[str, Any] | None:
    path = parquet_root / f"{symbol}_features.parquet"
    if source_exists(path):
        frame = (
            source_pl.scan_parquet(path)
            .filter(pl.col("date") == trading_date)
            .select("date", "open", "max", "min", "close")
            .collect()
        )
        if frame.height > 1:
            raise ValueError(
                f"duplicate per-symbol daily row for {symbol} on {trading_date}"
            )
        if frame.height == 1:
            return {
                **frame.row(0, named=True),
                "_official_source": "per_symbol_official_features",
            }
    return _official_aggregate_daily_rows(
        twse_daily_ohlcv_path,
        tpex_daily_ohlcv_path,
        trading_date,
    ).get(symbol)


def _official_zero_volume_no_ohlc(daily: Mapping[str, Any]) -> bool:
    """Only an explicit zero-volume venue row proves an entire no-print day."""
    volume = daily.get("volume_shares")
    if volume is None or isinstance(volume, bool):
        return False
    try:
        number = float(volume)
    except (TypeError, ValueError):
        return False
    return (math.isfinite(number) and number == 0.0
            and all(daily.get(name) is None for name in ("open", "max", "min", "close")))


def _verified_official_open_fallbacks(
    *, raw_root: Path, trading_date: date, canonical_opens: Mapping[str, float],
    symbols: set[str],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Pin daily source bytes; do not infer when that session's first trade was."""
    from scripts.settle_tw_day_trade_official_close import official_closes

    daily, sources = official_closes(raw_root, trading_date, pin_sources=True)
    proof_created_at = datetime.now(TAIPEI).isoformat(timespec="microseconds")
    proofs: dict[str, dict[str, Any]] = {}
    for symbol in symbols:
        row = daily.get(symbol) or {}
        values = row.get("official_row") or {}
        opening = _finite(str(values.get("開盤價", values.get("開盤"))).replace(",", ""))
        try:
            volume = float(str(values.get("成交股數", values.get("成交量"))).replace(",", ""))
        except (TypeError, ValueError):
            continue
        canonical = _finite(canonical_opens.get(symbol))
        if not (opening is not None and canonical is not None
                and math.isclose(opening, canonical, rel_tol=0, abs_tol=1e-8)
                and math.isfinite(volume) and volume > 0 and volume.is_integer()):
            continue
        proofs[symbol] = {
            "contract": HISTORICAL_OPEN_FALLBACK_CONTRACT,
            "session_date": trading_date.isoformat(), "symbol": symbol, "price": opening,
            "source_path": row["source_path"], "source_sha256": row["source_sha256"],
            "source": row["source"], "opening_time_known": False,
            "proof_created_at": proof_created_at, "proof_clock_basis": "host_wall_clock",
            "full_quantity_assumed": True, "simulation_only": True,
            "broker_fill": False, "exchange_fill": False,
        }
    return proofs, sources


def _official_open_map(
    specs: list[ModeSpec],
    selected: Mapping[
        str, tuple[datetime, Path, Path, dict[str, Any], list[dict[str, Any]]]
    ],
    trading_date: date,
    *,
    twse_daily_ohlcv_path: Path,
    tpex_daily_ohlcv_path: Path,
    carried_symbols: Mapping[str, set[str]] | None = None,
) -> tuple[dict[str, float], dict[str, int], set[str]]:
    opens: dict[str, float] = {}
    source_counts: dict[str, int] = {}
    no_trade_symbols: set[str] = set()
    from stockagent.live.tw_share_replacement import halted_symbols
    for root in {twse_daily_ohlcv_path.parent, *(s.margin_corporate_action_reference_path.parent
                 for s in specs if s.margin_corporate_action_reference_path is not None)}:
        no_trade_symbols.update(halted_symbols(root, trading_date))
    # The venue aggregates are the direct official authority and already carry
    # the complete date slice.  Load each venue once instead of opening one
    # derived per-symbol parquet for every market row.  The per-symbol path is
    # retained only as a fallback for a symbol absent from both aggregates.
    aggregate_rows = _official_aggregate_daily_rows(
        twse_daily_ohlcv_path,
        tpex_daily_ohlcv_path,
        trading_date,
    )
    for spec in specs:
        rows = [*selected[spec.market][4],
                *({"symbol": symbol} for symbol in sorted((carried_symbols or {}).get(spec.market, set())))]
        for row in rows:
            symbol = str(row.get("symbol") or "")
            if not symbol or symbol in opens or symbol in no_trade_symbols:
                continue
            daily = aggregate_rows.get(symbol)
            if daily is None:
                daily = _official_daily_row(
                    spec.parquet_root,
                    symbol,
                    trading_date,
                    twse_daily_ohlcv_path,
                    tpex_daily_ohlcv_path,
                )
            if daily is None:
                continue
            opening = float(daily.get("open") or math.nan)
            if math.isfinite(opening) and opening > 0.0:
                opens[symbol] = opening
                source = str(daily.get("_official_source") or "unknown")
                source_counts[source] = source_counts.get(source, 0) + 1
            elif _official_zero_volume_no_ohlc(daily):
                # Missing OHLC with positive/unknown volume is ambiguous
                # (for example, an odd-lot-only session), not no-trade proof.
                no_trade_symbols.add(symbol)
    return opens, source_counts, no_trade_symbols


def _previous_official_last_trades(
    *, symbols: set[str], trading_date: date, twse_path: Path, tpex_path: Path,
) -> dict[str, dict[str, Any]]:
    """Latest earlier positive-volume regular-session close, with date/venue.

    An absent or zero-volume daily row is not itself a last trade. Do not use
    today's daily close, an indicative price, or a corporate-action reference.
    """
    if not symbols:
        return {}
    frames = []
    for path, symbol_col, open_col, close_col, venue in (
        (twse_path, "證券代號", "開盤價", "收盤價", "twse_daily_ohlcv"),
        (tpex_path, "代號", "開盤", "收盤", "tpex_daily_ohlcv"),
    ):
        if not source_exists(path):
            continue
        def number(column: str) -> pl.Expr:
            return (pl.col(column).cast(pl.String).str.strip_chars()
                    .str.replace_all(",", "").cast(pl.Float64, strict=False))
        frame = (source_pl.scan_parquet(path)
                 .select(pl.col(symbol_col).cast(pl.String).str.strip_chars().alias("symbol"),
                         pl.col("date").cast(pl.String).str.to_date("%Y-%m-%d", strict=False).alias("date"),
                         number(open_col).alias("open"), number(close_col).alias("close"),
                         number("成交股數").alias("volume"), pl.lit(venue).alias("source"))
                 .filter(pl.col("symbol").is_in(sorted(symbols))
                         & (pl.col("date") < trading_date)
                         & (pl.col("volume") > 0) & (pl.col("open") > 0)
                         & (pl.col("close") > 0))
                 .collect(engine="streaming"))
        if frame.height:
            frames.append(frame)
    if not frames:
        return {}
    by_symbol: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in pl.concat(frames, how="vertical").iter_rows(named=True):
        by_symbol[row["symbol"]].append(row)
    result: dict[str, dict[str, Any]] = {}
    for symbol, rows in by_symbol.items():
        latest_day = max(row["date"] for row in rows)
        latest = [row for row in rows if row["date"] == latest_day]
        if len(latest) != 1:
            # Duplicated venue/day identity needs investigation, not an
            # arbitrary source choice.
            continue
        row = latest[0]
        result[symbol] = {"price": float(row["close"]),
                          "session_date": latest_day.isoformat(),
                          "source": row["source"]}
    return result


def _causal_0901_reference_map(
    *, symbols: set[str], official_daily_opens: Mapping[str, float],
    first_minute_opens: Mapping[str, float], no_trade: set[str],
    prior_trades: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[str, float], dict[str, Any]]:
    """Use an observed first print, or a prior real trade for proven no-print.

    A post-close daily Open may have occurred after 09:01 and therefore cannot
    establish the historical opening reference by itself.
    """
    references: dict[str, float] = {}
    conflicts: list[str] = []
    carried: dict[str, dict[str, Any]] = {}
    for symbol in sorted(symbols):
        minute_open = _finite(first_minute_opens.get(symbol))
        official_open = _finite(official_daily_opens.get(symbol))
        if minute_open is not None and symbol in no_trade:
            conflicts.append(symbol)
        elif minute_open is not None:
            if official_open is not None and not math.isclose(minute_open, official_open, rel_tol=0, abs_tol=1e-8):
                conflicts.append(symbol)
            else:
                references[symbol] = minute_open
        elif symbol in no_trade:
            prior = prior_trades.get(symbol) or {}
            price = _finite(prior.get("price"))
            if price is not None and prior.get("session_date") and prior.get("source"):
                references[symbol] = price
                carried[symbol] = dict(prior)
    return references, {
        "contract": "receipt_verified_first_minute_or_previous_real_trade_reference_v1",
        "reference_only_not_execution_price": True,
        "requested_symbols": len(symbols),
        "resolved_symbols": len(references),
        "first_minute_trade_symbols": sorted(set(references) - set(carried)),
        "prior_trade_references": carried,
        "conflicting_source_symbols": conflicts,
        "unresolved_symbols": sorted(symbols - set(references)),
    }


def _capture_current_open_map(
    *,
    specs: list[ModeSpec],
    selected: Mapping[
        str, tuple[datetime, Path, Path, dict[str, Any], list[dict[str, Any]]]
    ],
    state_dir: Path,
    trading_date: date,
) -> tuple[dict[str, float], dict[str, Any]]:
    fallback_by_symbol: dict[str, float] = {}
    for spec in specs:
        for row in selected[spec.market][4]:
            if abs(float(row.get("target_weight") or 0.0)) <= 0.0:
                continue
            symbol = str(row.get("symbol") or "")
            try:
                fallback = float(row.get("open_price"))
            except (TypeError, ValueError):
                fallback = math.nan
            if symbol and math.isfinite(fallback) and fallback > 0.0:
                fallback_by_symbol.setdefault(symbol, fallback)
    symbols = sorted(fallback_by_symbol)
    snapshot = fetch_shioaji_stock_snapshots(
        symbols,
        np.asarray([fallback_by_symbol[symbol] for symbol in symbols]),
        cache_ttl_seconds=0.0,
    )
    open_prices = np.asarray(snapshot.open_prices, dtype=np.float64)
    available = np.asarray(snapshot.available_mask, dtype=bool)
    timestamps = np.asarray(snapshot.timestamps_ms, dtype=np.int64)
    rows: list[dict[str, Any]] = []
    resolved: dict[str, float] = {}
    for index, symbol in enumerate(symbols):
        opening = float(open_prices[index])
        valid = bool(available[index]) and math.isfinite(opening) and opening > 0.0
        if valid:
            resolved[symbol] = opening
        rows.append(
            {
                "trading_date": trading_date,
                "symbol": symbol,
                "open_price": opening if valid else None,
                "snapshot_available": bool(available[index]),
                "timestamp_ms": int(timestamps[index]),
                "source": snapshot.source,
            }
        )
    path = state_dir / "replay_open_data" / f"{trading_date.isoformat()}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path)
    return resolved, {
        "path": str(path),
        "sha256": _sha256(path),
        "requested_symbols": len(symbols),
        "snapshot_available_symbols": int(available.sum()),
        "valid_open_symbols": len(resolved),
        "source": snapshot.source,
    }


def _reuse_current_open_map(
    *,
    source_path: Path,
    state_dir: Path,
    trading_date: date,
) -> tuple[dict[str, float], dict[str, Any]]:
    """Reuse a retained same-session Shioaji open snapshot without more quota."""

    source_path = source_path.resolve()
    if not source_path.is_file():
        raise FileNotFoundError(source_path)
    frame = pl.read_parquet(source_path)
    required = {
        "trading_date",
        "symbol",
        "open_price",
        "snapshot_available",
        "timestamp_ms",
        "source",
    }
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(
            f"{source_path} missing cached-open columns: {sorted(missing)}"
        )
    frame = frame.filter(pl.col("trading_date").cast(pl.Date) == trading_date)
    if frame.is_empty():
        raise ValueError(
            f"{source_path} has no rows for current session {trading_date}"
        )
    if frame.select(pl.col("symbol").n_unique()).item() != frame.height:
        raise ValueError(f"{source_path} has duplicate symbols")
    resolved = {
        str(row["symbol"]): float(row["open_price"])
        for row in frame.to_dicts()
        if bool(row.get("snapshot_available"))
        and row.get("open_price") is not None
        and math.isfinite(float(row["open_price"]))
        and float(row["open_price"]) > 0.0
    }
    if not resolved:
        raise ValueError(f"{source_path} has no valid session-open prices")
    source_values = sorted(
        {
            str(value or "").strip()
            for value in frame.get_column("source").to_list()
            if str(value or "").strip()
        }
    )
    if source_values and all("official" in value.lower() for value in source_values):
        canonical_source = "retained_same_session_official_open_snapshot"
    else:
        canonical_source = "retained_same_session_shioaji_snapshot_session_open"
    destination = state_dir / "replay_open_data" / f"{trading_date.isoformat()}.parquet"
    destination.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(destination)
    return resolved, {
        "path": str(destination),
        "sha256": _sha256(destination),
        "reused_from_path": str(source_path),
        "reused_from_sha256": _sha256(source_path),
        "requested_symbols": frame.height,
        "snapshot_available_symbols": int(
            frame.select(pl.col("snapshot_available").sum()).item()
        ),
        "valid_open_symbols": len(resolved),
        "source": canonical_source,
        "source_values": source_values,
        "canonical_source": canonical_source,
        "additional_shioaji_requests": 0,
    }


def _reuse_retained_signal_open_map(
    *,
    specs: list[ModeSpec],
    selected: Mapping[
        str,
        tuple[datetime, Path, Path, dict[str, Any], list[dict[str, Any]]],
    ],
    state_dir: Path,
    trading_date: date,
) -> tuple[dict[str, float], dict[str, Any]]:
    """Materialize already-observed same-session opens from retained signals.

    Every selected signal must explicitly attest that the live session-open
    feature was applied.  Official TWSE/TPEx MIS evidence is canonical when it
    exists. Same-tier observations must agree exactly; a disagreement fails the
    replay closed, while a lower-tier Shioaji mismatch remains visible in the
    receipt instead of being silently selected.
    """

    candidates: dict[str, list[dict[str, Any]]] = {}
    actionable_symbols: set[str] = set()
    evidence: list[dict[str, Any]] = []
    for spec in specs:
        generated_at, summary_path, weights_path, summary, rows = selected[spec.market]
        if not bool(summary.get("live_session_open_feature_applied")):
            raise ValueError(
                f"{spec.market}: retained signal does not attest an observed session open"
            )
        price_source = str(summary.get("price_source") or "").strip()
        if not price_source:
            raise ValueError(f"{spec.market}: retained signal has no price_source")
        evidence.append(
            {
                "market": spec.market,
                "generated_at": generated_at.isoformat(timespec="seconds"),
                "price_source": price_source,
                "summary_path": str(summary_path.resolve()),
                "summary_sha256": _sha256(summary_path),
                "weights_path": str(weights_path.resolve()),
                "weights_sha256": _sha256(weights_path),
            }
        )
        timestamp_ms = int(generated_at.timestamp() * 1_000)
        for row in rows:
            symbol = str(row.get("symbol") or "")
            if symbol and abs(float(row.get("target_weight") or 0.0)) > 0.0:
                actionable_symbols.add(symbol)
            try:
                opening = float(row.get("open_price"))
            except (TypeError, ValueError):
                opening = math.nan
            if not symbol or not (math.isfinite(opening) and opening > 0.0):
                continue
            candidates.setdefault(symbol, []).append(
                {
                    "market": spec.market,
                    "open_price": opening,
                    "price_source": price_source,
                    "timestamp_ms": timestamp_ms,
                }
            )

    observations: dict[str, dict[str, Any]] = {}
    conflicts: list[dict[str, Any]] = []
    noncanonical_mismatches: list[dict[str, Any]] = []
    for symbol in sorted(actionable_symbols):
        available = candidates.get(symbol, [])
        official = [
            item
            for item in available
            if (
                str(item["price_source"]).lower().startswith("twse_tpex:mis")
                or "official_mis_session_open" in str(item["price_source"]).lower()
            )
        ]
        preferred = official or available
        if not preferred:
            continue
        canonical = preferred[0]
        preferred_conflicts = [
            item
            for item in preferred[1:]
            if not math.isclose(
                float(item["open_price"]),
                float(canonical["open_price"]),
                rel_tol=0.0,
                abs_tol=1e-9,
            )
        ]
        if preferred_conflicts:
            conflicts.append(
                {
                    "symbol": symbol,
                    "canonical_market": canonical["market"],
                    "canonical_open": canonical["open_price"],
                    "canonical_source": canonical["price_source"],
                    "conflicts": preferred_conflicts,
                }
            )
            continue
        mismatches = [
            item
            for item in available
            if not math.isclose(
                float(item["open_price"]),
                float(canonical["open_price"]),
                rel_tol=0.0,
                abs_tol=1e-9,
            )
        ]
        for item in mismatches:
            noncanonical_mismatches.append(
                {
                    "symbol": symbol,
                    "canonical_market": canonical["market"],
                    "canonical_open": canonical["open_price"],
                    "canonical_source": canonical["price_source"],
                    "noncanonical_market": item["market"],
                    "noncanonical_open": item["open_price"],
                    "noncanonical_source": item["price_source"],
                }
            )
        matching = [
            item
            for item in available
            if math.isclose(
                float(item["open_price"]),
                float(canonical["open_price"]),
                rel_tol=0.0,
                abs_tol=1e-9,
            )
        ]
        observations[symbol] = {
            "trading_date": trading_date,
            "symbol": symbol,
            "open_price": float(canonical["open_price"]),
            # Kept for compatibility with the immutable-open parquet reader.
            # The source field accurately identifies retained signal evidence.
            "snapshot_available": True,
            "timestamp_ms": min(int(item["timestamp_ms"]) for item in matching),
            "source": (
                "retained_live_signal_open_feature:" + str(canonical["price_source"])
            ),
            "markets": sorted({str(item["market"]) for item in matching}),
            "price_sources": sorted({str(item["price_source"]) for item in matching}),
        }
    if conflicts:
        raise ValueError(
            "retained signal session-open conflict: "
            + json.dumps(conflicts[:20], ensure_ascii=False, sort_keys=True)
        )
    if not observations:
        raise ValueError("retained signals contain no valid actionable session opens")

    rows = [observations[symbol] for symbol in sorted(observations)]
    path = state_dir / "replay_open_data" / f"{trading_date.isoformat()}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(path)
    resolved = {
        symbol: float(row["open_price"]) for symbol, row in observations.items()
    }
    return resolved, {
        "path": str(path),
        "sha256": _sha256(path),
        "requested_symbols": len(actionable_symbols),
        "snapshot_available_symbols": len(observations),
        "valid_open_symbols": len(resolved),
        "source": "retained_live_signal_open_feature",
        "source_signal_evidence": evidence,
        "cross_mode_open_conflicts": 0,
        "official_mis_preferred_over_other_sources": True,
        "noncanonical_open_mismatch_count": len(noncanonical_mismatches),
        "noncanonical_open_mismatches": noncanonical_mismatches,
        "additional_shioaji_requests": 0,
    }


def _close_quotes(
    engine: TwDayTradeSimulationEngine,
    specs_by_market: Mapping[str, ModeSpec],
    *,
    trading_date: date,
    quote_at: datetime,
    twse_daily_ohlcv_path: Path,
    tpex_daily_ohlcv_path: Path,
    official_raw_root: Path | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    quotes: dict[str, dict[str, Any]] = {}
    missing: list[str] = []
    open_mismatches: list[dict[str, Any]] = []
    observed_symbols: set[str] = set()
    source_counts: dict[str, int] = {}
    official_no_trade_carried: list[str] = []
    official_prices = {}
    official_sources = []
    if any(s.terminal_liquidation_unlimited_capacity for s in specs_by_market.values()):
        from scripts.settle_tw_day_trade_official_close import official_closes
        if official_raw_root is None:
            raise ValueError("unlimited terminal replay requires retained official reports")
        official_prices, official_sources = official_closes(official_raw_root, trading_date, pin_sources=True)
    from stockagent.live.tw_share_replacement import halted_symbols
    halted = set().union(*(halted_symbols(root, trading_date) for root in {
        twse_daily_ohlcv_path.parent, *(s.margin_corporate_action_reference_path.parent
            for s in specs_by_market.values() if s.margin_corporate_action_reference_path is not None)}))
    for market, spec in specs_by_market.items():
        mode = engine.state["modes"][market]
        if str(mode.get("session_date") or "") != trading_date.isoformat():
            continue
        for position in (mode.get("positions") or {}).values():
            if int(position.get("signed_shares") or 0) == 0:
                continue
            symbol = str(position.get("symbol") or "")
            if symbol in observed_symbols:
                continue
            observed_symbols.add(symbol)
            row = _official_daily_row(
                spec.parquet_root,
                symbol,
                trading_date,
                twse_daily_ohlcv_path,
                tpex_daily_ohlcv_path,
            )
            if row is None or not math.isfinite(float(row.get("close") or math.nan)):
                if (position.get("margin_carry_contract") == MARGIN_CARRY_CONTRACT
                        and (symbol in halted or (row is not None and
                        all(_finite(row.get(key)) is None for key in ("open", "max", "min", "close"))))):
                    official_no_trade_carried.append(symbol)
                    continue
                missing.append(symbol)
                continue
            entry_open = float(position.get("sizing_open_price") or math.nan)
            official_open = float(row.get("open") or math.nan)
            if str(position.get("entry_at") or "")[:10] == trading_date.isoformat() and not math.isclose(entry_open, official_open, rel_tol=0.0, abs_tol=1e-9):
                open_mismatches.append(
                    {
                        "symbol": symbol,
                        "signal_open": entry_open,
                        "official_open": official_open,
                    }
                )
            close_price = float(row["close"])
            official_source = str(row.get("_official_source") or "unknown")
            source_counts[official_source] = source_counts.get(official_source, 0) + 1
            quotes[symbol] = {
                "symbol": symbol,
                "open": official_open,
                "last": close_price,
                "bid": None if spec.realistic_execution else close_price,
                "ask": None if spec.realistic_execution else close_price,
                "minute_volume_lots": None if spec.realistic_execution else PAPER_LIQUIDITY_LOTS,
                "bid_volume": None if spec.realistic_execution else PAPER_LIQUIDITY_LOTS,
                "ask_volume": None if spec.realistic_execution else PAPER_LIQUIDITY_LOTS,
                "quote_at": quote_at.isoformat(timespec="seconds"),
                "source": f"{official_source}:session_close_replay",
                "fill_contract": HISTORICAL_OFFICIAL_CLOSE_FILL_CONTRACT,
                "depth_assumption": (
                    "full_residual_at_official_close_no_historical_auction_depth_claim"
                ),
            }
            if spec.terminal_liquidation_unlimited_capacity:
                proof = official_prices.get(symbol) or {}
                raw_row = proof.get("official_row") or {}
                volume = _finite(str(raw_row.get("成交股數", raw_row.get("成交量", ""))).replace(",", ""))
                if proof.get("price") is None or volume is None or volume <= 0:
                    raise ValueError(f"no traded official terminal close: {trading_date}/{symbol}")
                if not math.isclose(close_price, proof["price"], rel_tol=0, abs_tol=1e-9):
                    raise ValueError(f"official terminal close sources disagree: {trading_date}/{symbol}")
                quotes[symbol]["session_close_evidence"] = {
                    "session_date": proof["official_date"], "symbol": symbol, "price": proof["price"],
                    "source": proof["source"], "source_sha256": proof["source_sha256"],
                    "source_path": proof["source_path"], "price_basis": proof["price_basis"],
                }
    if missing:
        raise ValueError(
            f"official close unavailable for {trading_date}: {sorted(missing)}"
        )
    return quotes, {
        "position_symbols": len(observed_symbols),
        "official_close_covered_symbols": len(quotes),
        "recorded_open_matches_official": not open_mismatches,
        "recorded_open_mismatches": open_mismatches,
        "official_source_counts": source_counts,
        "official_no_trade_carried_symbols": sorted(official_no_trade_carried),
        "terminal_close_sources": official_sources,
    }


def _position_stats(mode: Mapping[str, Any]) -> dict[str, Any]:
    positions = [
        row
        for row in (mode.get("positions") or {}).values()
        if isinstance(row, Mapping)
    ]
    return {
        "position_rows": len(positions),
        "open_position_rows": sum(
            int(row.get("signed_shares") or 0) != 0 for row in positions
        ),
        "long_shares": sum(
            max(int(row.get("signed_shares") or 0), 0) for row in positions
        ),
        "short_shares": sum(
            max(-int(row.get("signed_shares") or 0), 0) for row in positions
        ),
        "engine_status": mode.get("engine_status"),
        "execution_realism_contract": mode.get("execution_realism_contract"),
        "margin_carry_contract": mode.get("margin_carry_contract"),
        "margin_carry_position_count": mode.get("margin_carry_position_count", 0),
        "cumulative_carry_cost_twd": mode.get("cumulative_carry_cost_twd", 0.0),
        "capital_sizing_basis": mode.get("capital_sizing_basis"),
        "session_sizing_nav_twd": mode.get("session_sizing_nav_twd"),
        "funding_assumption": mode.get("funding_assumption"),
        "execution_evidence_complete": mode.get("execution_evidence_complete"),
        "terminal_flatten_count": int(mode.get("terminal_flatten_count") or 0),
        "terminal_close_contract": mode.get("terminal_close_contract"),
        **({"research_short_limit_up_close_penalty_rate": mode["research_short_limit_up_close_penalty_rate"]}
           if mode.get("research_short_limit_up_close_penalty_rate") else {}),
        "entry_fill_policy": mode.get("entry_fill_policy"),
        "entry_fill_contract": mode.get("entry_fill_contract"),
        "entry_price_guard_contract": mode.get("entry_price_guard_contract"),
        "entry_fill_is_synthetic": bool(mode.get("entry_fill_is_synthetic", False)),
        "signal_counts": mode.get("signal_counts") or {},
        "entry_fill_count": int(mode.get("entry_fill_count") or 0),
        "entry_best_quote_fill_count": int(
            mode.get("entry_best_quote_fill_count") or 0
        ),
        "entry_synthetic_fallback_fill_count": int(
            mode.get("entry_synthetic_fallback_fill_count") or 0
        ),
        "entry_official_open_fill_count": int(
            mode.get("entry_official_open_fill_count") or 0
        ),
        "entry_0901_vwap_fill_count": int(
            mode.get("entry_0901_vwap_fill_count") or 0
        ),
        "entry_0901_close_fill_count": int(
            mode.get("entry_0901_close_fill_count") or 0
        ),
        "entry_0901_minute_price_fill_count": int(
            mode.get("entry_0901_minute_price_fill_count")
            or mode.get("entry_0901_vwap_fill_count")
            or 0
        ),
        "entry_post_0901_minute_price_fill_count": int(
            mode.get("entry_post_0901_minute_price_fill_count") or 0
        ),
        "rebalance_reduction_post_0901_fill_count": int(
            mode.get("rebalance_reduction_post_0901_fill_count") or 0
        ),
        "pending_reduction_shares": int(
            mode.get("pending_reduction_shares") or 0
        ),
        "entry_prior_paper_fill_reused_count": int(
            mode.get("entry_prior_paper_fill_reused_count") or 0
        ),
        "entry_requested_shares": int(mode.get("entry_requested_shares") or 0),
        "entry_filled_shares": int(mode.get("entry_filled_shares") or 0),
        "entry_unfilled_shares": int(mode.get("entry_unfilled_shares") or 0),
    }


def _classify_missing_intraday_paths(missing_symbols: set[str], *,
                                     held_symbols: set[str],
                                     official_no_trade_carries: set[str]) -> dict[str, list[str]]:
    """Missing inventory marks block; never-filled targets remain visibly unfilled."""
    unresolved = missing_symbols - official_no_trade_carries
    return {"missing_held_symbols": sorted(unresolved & held_symbols),
            "unavailable_unopened_entry_symbols": sorted(unresolved - held_symbols)}


def _minute_bar_rows(
    roots: tuple[Path, ...],
    *,
    trading_date: date,
    symbols: set[str],
    requested_minutes: frozenset[time] | None = None,
    include_explicit_terminal_zero: bool = False,
) -> tuple[dict[str, dict[str, dict[str, float]]], dict[str, Any]]:
    """Load retained right-labelled OHLCV; optionally materialize only given minutes.

    Source ownership is selected using all valid rows, even when only a subset
    of minutes is returned.  An absent requested minute must not silently select
    a different source for the same symbol/session.

    The terminal capacity reader alone may request an explicitly reported zero
    at 13:30. Such a row measures capacity, not an executable price or a mark.
    """
    if include_explicit_terminal_zero and requested_minutes != frozenset({time(13, 30)}):
        raise ValueError("zero capacity is only admissible in the dedicated terminal read")

    unresolved = set(symbols)
    output: dict[str, dict[str, dict[str, float]]] = {}
    source_counts: dict[str, int] = {}
    source_files_used: set[Path] = set()
    source_symbols: dict[Path, set[str]] = defaultdict(set)
    zero_volume_rows = 0
    unverified_volume_rows = 0

    def accept(frame: pl.DataFrame, source: Path) -> None:
        nonlocal unresolved, zero_volume_rows, unverified_volume_rows
        if not frame.height:
            return
        source_text = str(source.resolve())
        # A partition repeats its path for every minute. Resolve each distinct
        # provenance path once per frame, not once per observation; recheck the
        # mappings before committing the frame so redirects are still rejected.
        resolved_sources: dict[str, Path] = {source_text: Path(source_text)}
        schema = set(frame.columns)
        volume_expr = (
            pl.col("volume_shares").cast(pl.Float64, strict=False)
            if "volume_shares" in schema
            else pl.lit(None, dtype=pl.Float64)
        )
        amount_expr = (
            pl.col("Amount").cast(pl.Float64, strict=False)
            if "Amount" in schema
            else pl.lit(None, dtype=pl.Float64)
        )
        normalized = frame.select(
            pl.col("symbol").cast(pl.String),
            pl.col("ts").cast(pl.Datetime("ns")),
            pl.col("Open").cast(pl.Float64, strict=False),
            pl.col("High").cast(pl.Float64, strict=False),
            pl.col("Low").cast(pl.Float64, strict=False),
            pl.col("Close").cast(pl.Float64, strict=False),
            volume_expr.alias("volume_shares"),
            amount_expr.alias("Amount"),
            *[
                pl.col(name).cast(pl.Float64, strict=False)
                for name in ("Volume", "contract_unit")
                if name in schema and ("volume_shares" not in schema
                                       or (include_explicit_terminal_zero and name == "Volume"))
            ],
            *([pl.col("volume_unit_proof")] if include_explicit_terminal_zero
              and "volume_unit_proof" in schema else []),
            (
                pl.col("_source_path")
                if "_source_path" in schema
                else pl.lit(source_text)
            ).alias("_source_path"),
        )
        accepted_symbols: set[str] = set()
        accepted_sources: dict[str, Path] = {}
        for row in normalized.iter_rows(named=True):
            symbol = str(row.get("symbol") or "")
            stamp = row.get("ts")
            close = _finite(row.get("Close"))
            if symbol not in unresolved or not isinstance(stamp, datetime) or close is None:
                continue
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=TAIPEI)
            else:
                stamp = stamp.astimezone(TAIPEI)
            if stamp.date() != trading_date:
                continue
            if "volume_shares" not in schema:
                # Legacy stock KBars can encode Volume as lots or shares.
                # The contract unit alone is not proof of that raw encoding.
                # Reuse the observed Amount/OHLC test; unresolved positive
                # quantities cannot supply either capacity or a price mark.
                _, _, row["volume_shares"] = resolve_observed_minute_execution_price(
                    amount=row.get("Amount"),
                    raw_volume=row.get("Volume"),
                    contract_unit=row.get("contract_unit"),
                    low=row.get("Low"),
                    high=row.get("High"),
                    close=close,
                )
                if (
                    row["volume_shares"] is None
                    and (_finite(row.get("Volume")) or 0) > 0
                ):
                    unverified_volume_rows += 1
                    continue
            volume = max(0.0, float(row.get("volume_shares") or 0.0))
            if math.isfinite(volume):
                if abs(volume - round(volume)) > 1e-6:
                    unverified_volume_rows += 1
                    continue
                volume = float(round(volume))
            if not math.isfinite(volume) or volume <= 0.0:
                # Some source KBars pad the clock with yesterday's/reference
                # price even before the first trade. Those rows must neither
                # refresh inventory marks nor trigger a resting stop/limit.
                if not (include_explicit_terminal_zero and stamp.time() == time(13, 30)
                        and row.get("volume_shares") == row.get("Volume") == row.get("Amount") == 0
                        and row.get("volume_unit_proof") == "zero_trade"):
                    zero_volume_rows += 1
                    continue
            raw_source = str(row.get("_source_path") or source_text)
            row_source = resolved_sources.get(raw_source)
            if row_source is None:
                row_source = resolved_sources[raw_source] = Path(raw_source).resolve()
            selected_source = accepted_sources.get(symbol)
            if selected_source is not None and selected_source != row_source:
                # Overlapping chunks are not merged. One symbol/session must
                # have one deterministic source so an independent verifier can
                # reproduce both prints and explicit no-print minutes.
                continue
            accepted_symbols.add(symbol)
            accepted_sources.setdefault(symbol, row_source)
            if requested_minutes is not None and stamp.time() not in requested_minutes:
                continue
            amount = _finite(row.get("Amount"))
            vwap = amount / volume if amount is not None and volume > 0.0 else close
            output.setdefault(symbol, {})[stamp.isoformat(timespec="minutes")] = {
                "open": float(_finite(row.get("Open")) or close),
                "high": float(_finite(row.get("High")) or close),
                "low": float(_finite(row.get("Low")) or close),
                "close": float(close),
                "vwap": float(vwap),
                "volume_shares": volume,
                **({"explicit_zero_trade": True} if volume == 0 else {}),
            }
        if any(Path(raw).resolve() != path for raw, path in resolved_sources.items()):
            raise ValueError("minute source path redirected during frame read")
        if accepted_symbols:
            source_files_used.update(accepted_sources.values())
            for symbol, path in accepted_sources.items():
                source_symbols[path].add(symbol)
                key = str(path)
                source_counts[key] = source_counts.get(key, 0) + 1
            unresolved -= accepted_symbols

    for root in roots:
        if not unresolved:
            break
        partition = root / f"trade_date={trading_date.isoformat()}" / "data.parquet"
        if partition.is_file():
            schema = set(pl.read_parquet_schema(partition).names())
            columns = [
                name
                for name in (
                    "symbol", "ts", "Open", "High", "Low", "Close", "Volume",
                    "Amount", "volume_shares", "contract_unit",
                    *(("volume_unit_proof",) if include_explicit_terminal_zero else ()),
                )
                if name in schema
            ]
            frame = (
                pl.scan_parquet(partition)
                .filter(pl.col("symbol").is_in(sorted(unresolved)))
                .select(columns)
                .collect(engine="streaming")
            )
            accept(frame, partition)
        chunk_paths: list[Path] = []
        for symbol in sorted(unresolved):
            for path in sorted((root / "minute_chunks" / symbol).glob("*.parquet")):
                boundary = path.stem.split("_")
                if len(boundary) != 2 or not (
                    boundary[0] <= trading_date.isoformat() <= boundary[1]
                ):
                    continue
                chunk_paths.append(path)
        schema_groups: dict[tuple[str, ...], list[Path]] = {}
        for path in chunk_paths:
            schema_groups.setdefault(
                tuple(pl.read_parquet_schema(path).names()), []
            ).append(path)
        for schema_tuple, paths in schema_groups.items():
            schema = set(schema_tuple)
            columns = [
                name
                for name in (
                    "symbol", "date", "ts", "Open", "High", "Low", "Close",
                    "Volume", "Amount", "volume_shares", "contract_unit",
                    *(("volume_unit_proof",) if include_explicit_terminal_zero else ()),
                )
                if name in schema
            ]
            lazy = pl.scan_parquet(
                sorted(paths), include_file_paths="_source_path"
            )
            if "date" in schema:
                lazy = lazy.filter(pl.col("date").cast(pl.Date) == trading_date)
            frame = lazy.select(*columns, "_source_path").collect(
                engine="streaming"
            )
            accept(frame, root)
    source_files = []
    for path in sorted(source_files_used):
        stat = path.stat()
        digest = _sha256(path)
        # A mutable research partition or repaired chunk must not be allowed to
        # change while the replay is being committed.  The digest is also the
        # exact source pin consumed by the independent minute-curve verifier.
        current = path.stat()
        if (
            stat.st_size,
            stat.st_mtime_ns,
            stat.st_ctime_ns,
        ) != (
            current.st_size,
            current.st_mtime_ns,
            current.st_ctime_ns,
        ):
            raise RuntimeError(f"minute source changed while hashing: {path}")
        source_files.append(
            {
                "path": str(path),
                "size_bytes": stat.st_size,
                "mtime_ns": stat.st_mtime_ns,
                "sha256": digest,
                "symbols": sorted(source_symbols[path]),
                "symbol_count": len(source_symbols[path]),
            }
        )
    return output, {
        "requested_symbols": len(symbols),
        "ignored_zero_volume_rows": zero_volume_rows,
        "ignored_unverified_volume_rows": unverified_volume_rows,
        "resolved_symbols": len(output),
        "missing_symbols": sorted(
            set(symbols) - set(output) if requested_minutes is not None else unresolved
        ),
        "source_counts": dict(sorted(source_counts.items())),
        "source_files": source_files,
    }


def _local_first_minute_session_opens(
    roots: tuple[Path, ...],
    *,
    trading_date: date,
    symbols: set[str],
) -> tuple[dict[str, float], dict[str, Any]]:
    """Resolve only the first positive-volume right-labelled 09:01 Open."""

    books, receipt = _local_0901_vwap_rows(
        minute_roots=roots,
        trading_date=trading_date,
        symbols=sorted(symbols),
    )
    opens = {
        symbol: opening
        for symbol, book in books.items()
        if (opening := _finite(book.get("session_open_price_0900"))) is not None
    }
    return opens, {
        **receipt,
        "contract": "first_positive_volume_right_labelled_09_01_bar_open",
        "resolved_first_minute_open_symbols": len(opens),
    }


def _bar_quote(
    position: Mapping[str, Any],
    bar: Mapping[str, float],
    *,
    observed: datetime,
    bid: float | None,
    ask: float | None,
    last: float | None = None,
    full_target: bool = False,
) -> dict[str, Any]:
    observed_lots = max(0.0, float(bar.get("volume_shares") or 0.0) / 1_000.0)
    lots = PAPER_LIQUIDITY_LOTS if full_target and observed_lots > 0 else observed_lots
    return {
        "symbol": str(position.get("symbol") or ""),
        "last": float(last if last is not None else bar["close"]),
        "bid": bid,
        "ask": ask,
        "bid_volume": lots,
        "ask_volume": lots,
        "minute_volume_lots": lots,
        "quote_at": observed.isoformat(timespec="seconds"),
        "source": "retained_right_labelled_1m_ohlcv_counterfactual",
        "fill_contract": (
            HISTORICAL_FULL_KBAR_FILL_CONTRACT if full_target
            else HISTORICAL_KBAR_FILL_CONTRACT
        ),
        "depth_assumption": (
            "full_target_if_positive_trade_bar_no_liquidity_or_exchange_fill_claim"
            if full_target else "50pct_observed_minute_volume_no_level_one_depth_claim"
        ),
        "observed_minute_volume_lots": observed_lots,
        "historical_bar_open": float(bar["open"]),
        "historical_bar_high": float(bar["high"]),
        "historical_bar_low": float(bar["low"]),
        # High/Low may prove a resting limit was touched; neither is the
        # minute-end inventory valuation. Keep execution and marking separate.
        "historical_minute_valuation": True,
        "valuation_price_0901": float(bar["close"]),
    }


def _capacity_from_bar(position: Mapping[str, Any], bar: Mapping[str, float]) -> int:
    lot_size = int(position.get("lot_size") or 1_000)
    return (
        int(
            math.floor(
                max(0.0, float(bar.get("volume_shares") or 0.0))
                * MINUTE_VOLUME_PARTICIPATION
                / lot_size
            )
        )
        * lot_size
    )


def _apply_historical_kbar_brackets(
    engine: TwDayTradeSimulationEngine,
    *,
    market: str,
    bars: Mapping[str, Mapping[str, Mapping[str, float]]],
    observed: datetime,
    append_mark: bool = True,
    allow_take_profit: bool = True,
) -> dict[str, dict[str, Any]]:
    """Replay brackets conservatively from a completed one-minute range.

    If both stop and take-profit are touched inside one minute, the stop is
    processed first.  This avoids using unknowable intraminute ordering to
    improve the counterfactual result.
    """

    mode = engine.state["modes"][market]
    full_target = mode.get("entry_fill_contract") in REPLAY_FULL_COUNTERFACTUAL_CONTRACTS
    valuation_quotes: dict[str, dict[str, Any]] = {}
    minute_key = observed.isoformat(timespec="minutes")
    for position in (mode.get("positions") or {}).values():
        if int(position.get("signed_shares") or 0) == 0:
            continue
        symbol = str(position.get("symbol") or "")
        bar = (bars.get(symbol) or {}).get(minute_key)
        if bar is None:
            continue
        side = str(position.get("side") or "")
        take_profit = float(position["take_profit_price"])
        stop = float(position["stop_trigger_price"])
        if mode.get("paper_day_bracket"):
            close = float(bar["close"])
            quote = _bar_quote(position, bar, observed=observed,
                bid=None, ask=None, full_target=full_target)
            engine._paper_bracket(position, mode, quote, observed, historical=True,
                                  allow_take_profit=allow_take_profit)
            if int(position.get("signed_shares") or 0):
                valuation_quotes[symbol] = _bar_quote(position, bar, observed=observed,
                    bid=close if side == "long" else None, ask=close if side == "short" else None,
                    full_target=full_target)
            continue
        stop_waiting = str(position.get("stop_order_status") or "").startswith(
            "triggered"
        )
        stop_hit = stop_waiting or (
            side == "long" and float(bar["low"]) <= stop
        ) or (side == "short" and float(bar["high"]) >= stop)
        take_profit_hit = allow_take_profit and ((
            side == "long" and float(bar["high"]) > take_profit
        ) or (side == "short" and float(bar["low"]) < take_profit))
        stop_crossed = ((side == "long" and float(bar["low"]) < stop)
                        or (side == "short" and float(bar["high"]) > stop))
        if (mode.get("historical_execution_continuation") or {}).get("contract") in INTERRUPTED_MINUTE_REPLAY_CONTRACTS:
            # The retained-inventory recovery does not turn a mere historical
            # touch into the user's strict-cross full-exit assumption. Keep an
            # actually latched earlier stop, rather than silently disarming it.
            stop_hit = stop_waiting or stop_crossed
        user_cross = bool(
            mode.get("historical_bracket_cross_assumption") == HISTORICAL_BRACKET_FULL_CROSS_CONTRACT
            and float(bar.get("volume_shares") or 0) > 0
            and ((stop_hit and stop_crossed) or (not stop_hit and take_profit_hit))
        )
        capacity = (
            abs(int(position.get("signed_shares") or 0))
            if (full_target or user_cross) and float(bar.get("volume_shares") or 0) > 0
            else _capacity_from_bar(position, bar)
        )
        if stop_hit:
            position["stop_order_status"] = "triggered_waiting_liquidity"
            if capacity > 0:
                execution = (float(bar["low"] if side == "long" else bar["high"])
                             if user_cross else float(bar["vwap"]))
                quote = _bar_quote(
                    position,
                    bar,
                    observed=observed,
                    bid=execution if side == "long" else None,
                    ask=execution if side == "short" else None,
                    last=stop,
                    full_target=full_target,
                )
                if user_cross:
                    quote.update(fill_contract=HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
                        depth_assumption="full_position_assumed_after_observed_strict_cross_no_exchange_fill_claim",
                        bracket_cross_evidence={"contract": HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
                            "symbol": symbol, "side": side, "bracket": "stop_loss", "trigger_price": stop,
                            "simulation_only": True, "broker_fill": False, "exchange_fill": False})
                engine._close_position(  # noqa: SLF001 - canonical ledger writer
                    position,
                    mode,
                    price=execution,
                    quote=quote,
                    now=observed,
                    reason=(
                        "stop_loss_inside_daily_limit_"
                        f"{int(position.get('price_limit_offset_ticks') or 0)}_tick_trigger"
                    ),
                    order_type="MKT",
                    quantity=capacity,
                )
        elif take_profit_hit and capacity > 0:
            # A resting limit crossed by the first trade receives the bar's
            # opening price, not a limit outside the observed minute range.
            execution = (max(take_profit, float(bar["open"])) if side == "long"
                         else min(take_profit, float(bar["open"])))
            quote = _bar_quote(
                position,
                bar,
                observed=observed,
                bid=execution if side == "long" else None,
                ask=execution if side == "short" else None,
                full_target=full_target,
            )
            if user_cross:
                quote.update(fill_contract=HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
                    depth_assumption="full_position_assumed_after_observed_strict_cross_no_exchange_fill_claim",
                    bracket_cross_evidence={"contract": HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
                        "symbol": symbol, "side": side, "bracket": "take_profit", "trigger_price": take_profit,
                        "simulation_only": True, "broker_fill": False, "exchange_fill": False})
            engine._close_position(  # noqa: SLF001 - canonical ledger writer
                position,
                mode,
                price=execution,
                quote=quote,
                now=observed,
                reason=(
                    "take_profit_inside_daily_limit_"
                    f"{int(position.get('price_limit_offset_ticks') or 0)}_tick"
                ),
                order_type="LMT",
                quantity=capacity,
            )
        if int(position.get("signed_shares") or 0) != 0:
            close = float(bar["close"])
            valuation_quotes[symbol] = _bar_quote(
                position,
                bar,
                observed=observed,
                bid=close if side == "long" else None,
                ask=close if side == "short" else None,
                full_target=full_target,
            )
    if append_mark:
        engine._mark_mode(  # noqa: SLF001 - one exact minute mark per mode
            market,
            observed,
            valuation_quotes,
            append_history=True,
        )
    return valuation_quotes


def _historical_pending_order_quotes(
    mode: Mapping[str, Any],
    bars: Mapping[str, Mapping[str, Mapping[str, float]]],
    *,
    observed: datetime,
) -> dict[str, dict[str, Any]]:
    """Build one source-backed quote per frozen reduction/entry remainder."""

    quotes: dict[str, dict[str, Any]] = {}
    minute_key = observed.isoformat(timespec="minutes")
    symbols = {
        str(symbol)
        for key in ("pending_reduction_orders", "pending_entry_orders")
        for symbol, order in (mode.get(key) or {}).items()
        if order.get("status") == "working"
        and int(order.get("remaining_shares") or 0) > 0
    }
    positions = mode.get("positions") or {}
    entry_orders = mode.get("pending_entry_orders") or {}
    for symbol in sorted(symbols):
        bar = (bars.get(symbol) or {}).get(minute_key)
        if bar is None or float(bar.get("volume_shares") or 0.0) <= 0.0:
            continue
        order = entry_orders.get(symbol) or {}
        template = order.get("position")
        if template is None:
            template = next(
                (
                    position
                    for position in positions.values()
                    if str(position.get("symbol") or "") == symbol
                    and int(position.get("signed_shares") or 0) != 0
                ),
                None,
            )
        if template is None:
            continue
        price = float(bar["vwap"])
        side = str(template["side"])
        quote = _bar_quote(
            template,
            bar,
            observed=observed,
            bid=price if side == "short" else None,
            ask=price if side == "long" else None,
            last=price,
        )
        quote.update(
            execution_price_minute=price,
            execution_price_method="minute_vwap",
            upper_limit=template.get("upper_limit"),
            lower_limit=template.get("lower_limit"),
        )
        quotes[symbol] = quote
    return quotes


def _historical_minute_valuation_quotes(
    mode: Mapping[str, Any],
    bars: Mapping[str, Mapping[str, Mapping[str, float]]],
    *,
    observed: datetime,
) -> dict[str, dict[str, Any]]:
    quotes: dict[str, dict[str, Any]] = {}
    minute_key = observed.isoformat(timespec="minutes")
    for position in (mode.get("positions") or {}).values():
        if int(position.get("signed_shares") or 0) == 0:
            continue
        symbol = str(position.get("symbol") or "")
        bar = (bars.get(symbol) or {}).get(minute_key)
        if bar is None:
            continue
        side = str(position.get("side") or "")
        close = float(bar["close"])
        quotes[symbol] = _bar_quote(
            position,
            bar,
            observed=observed,
            bid=close if side == "long" else None,
            ask=close if side == "short" else None,
        )
    return quotes


def _eod_kbar_quotes(
    mode: Mapping[str, Any],
    bars: Mapping[str, Mapping[str, Mapping[str, float]]],
    *,
    observed: datetime,
) -> dict[str, dict[str, Any]]:
    quotes: dict[str, dict[str, Any]] = {}
    full_target = mode.get("entry_fill_contract") in REPLAY_FULL_COUNTERFACTUAL_CONTRACTS
    minute_key = observed.isoformat(timespec="minutes")
    for position in (mode.get("positions") or {}).values():
        if int(position.get("signed_shares") or 0) == 0:
            continue
        symbol = str(position.get("symbol") or "")
        bar = (bars.get(symbol) or {}).get(minute_key)
        if bar is None:
            continue
        side = str(position.get("side") or "")
        close = float(bar["close"])
        if observed.time() == time(13, 20):
            day_array = np.asarray([np.datetime64(observed.date().isoformat(), "D")])
            security_type = position.get("security_type") or classify_tw_stock_or_etf(symbol) or "stock"
            lower, upper = _finite(position.get("lower_limit")), _finite(position.get("upper_limit"))
            if _unbounded_paper_etf(mode, position):
                if not (0 < float(bar["low"]) <= close <= float(bar["high"])
                        and math.isfinite(float(bar["high"])) and float(bar["volume_shares"]) > 0):
                    raise ValueError(f"{symbol}: invalid historical ETF bar")
                lower, upper = 0.0, math.inf
            elif lower is None or upper is None or not 0 < lower <= close <= upper:
                raise ValueError(f"{symbol}: historical passive exit requires exact daily limits")
            if side == "long":
                bid = close
                ask = min(upper, float(move_price_ticks_numpy(np.asarray([close]), 1, day_array, security_types=security_type)[0]))
            else:
                bid = max(lower, float(move_price_ticks_numpy(np.asarray([close]), -1, day_array, security_types=security_type)[0]))
                ask = close
        elif time(13, 20) < observed.time() < time(13, 24) or (
            observed.time() == time(13, 24) and mode.get("execution_realism_contract") == EXECUTION_REALISM_CONTRACT
        ):
            bid = float(bar["high"]) if side == "long" else close
            ask = float(bar["low"]) if side == "short" else close
        else:
            execution = float(bar["vwap"])
            bid = execution if side == "long" else None
            ask = execution if side == "short" else None
        quotes[symbol] = _bar_quote(
            position,
            bar,
            observed=observed,
            bid=bid,
            ask=ask,
            full_target=full_target,
        )
    return quotes


def _require_provisional_research_nav(mode: Mapping[str, Any], observed: datetime) -> None:
    """Do not propagate a trajectory through unimplemented absorbing default.

    A stale or missing mark cannot prove insolvency. Either way, this private
    replay stops before a later decision could reset or revive the account.
    """
    if not mode.get("provisional_minute_source_coverage"):
        return
    try:
        equity = float(mode["total_equity_twd"])
    except (KeyError, TypeError, ValueError):
        raise RuntimeError(f"provisional_research_nav_unavailable at {observed.isoformat()}") from None
    if not math.isfinite(equity) or equity <= 0:
        raise RuntimeError(f"provisional_research_nonpositive_nav_requires_reconciliation at {observed.isoformat()}")


def _observed_terminal_quotes_only(quotes: Mapping[str, Mapping[str, Any]],
                                   bars: Mapping[str, Mapping[str, Mapping[str, float]]],
                                   *, trading_date: date) -> dict[str, Mapping[str, Any]]:
    """Do not turn a daily close or an unknown auction into a trade print."""
    key = datetime.combine(trading_date, time(13, 30), tzinfo=TAIPEI).isoformat(timespec="minutes")
    accepted = {}
    for symbol, quote in quotes.items():
        bar = (bars.get(symbol) or {}).get(key) or {}
        proof = quote.get("session_close_evidence") or {}
        observed = _finite(bar.get("close"))
        official = _finite(proof.get("price")) if isinstance(proof, Mapping) else None
        if (_finite(bar.get("volume_shares")) is not None and observed is not None
                and official is not None and math.isclose(observed, official, rel_tol=0, abs_tol=1e-8)):
            accepted[symbol] = quote
    return accepted


def _settle_provisional_unobserved_terminal(
    engine: TwDayTradeSimulationEngine, *, markets: list[str], trading_date: date,
    official_quotes: Mapping[str, Mapping[str, Any]], accepted_quotes: Mapping[str, Mapping[str, Any]],
    bars: dict, coverage: dict, limit_path: Path, limit_sha: str,
    allow_official_close_reference: bool = False,
) -> dict[str, Any]:
    """Explicitly authorized research-only book assumptions; never fill journals."""
    pending = []
    for market in markets:
        mode = engine.state["modes"][market]
        if not mode.get("provisional_minute_source_coverage"):
            raise ValueError("nontrade settlement requires isolated provisional replay")
        for position in (mode.get("positions") or {}).values():
            symbol = str(position.get("symbol") or "")
            if int(position.get("signed_shares") or 0) and symbol not in accepted_quotes:
                proof = (official_quotes.get(symbol) or {}).get("session_close_evidence")
                if not isinstance(proof, Mapping):
                    raise ValueError(f"nontrade settlement needs official close: {trading_date}/{symbol}")
                pending.append((mode, position, dict(proof)))
    if not pending:
        return {"contract": NONTRADE_CONTRACT, "position_count": 0, "settled_shares": 0,
                "simulation_only": True, "simulated_fill": False, "broker_fill": False,
                "exchange_fill": False, "source_completeness_verified": False}
    symbols = {str(position["symbol"]) for _mode, position, _proof in pending}
    with_minutes, without_minutes = set(), set()
    for symbol in symbols:
        has_minute = False
        for key, bar in (bars.get(symbol) or {}).items():
            stamp = datetime.fromisoformat(str(key))
            if (stamp.utcoffset() == timedelta(hours=8) and stamp.date() == trading_date
                    and time(9, 1) <= stamp.time() <= time(13, 30)
                    and _finite(bar.get("close")) is not None
                    and _finite(bar.get("volume_shares")) is not None):
                has_minute = True
                break
        (with_minutes if has_minute else without_minutes).add(symbol)
    if without_minutes and not allow_official_close_reference:
        raise ValueError(f"no verified positive-volume minute observation: {trading_date}/{sorted(without_minutes)[0]}")
    references, pins = (select_pinned_last_minute_observations(day=trading_date, symbols=with_minutes,
                        bars=bars, coverage=coverage) if with_minutes else ({}, []))
    if without_minutes:
        # The caller already verified positive daily volume and the official
        # close against pinned raw bytes.  Its precise trade time, including
        # whether it followed the assumed entry, is unknown.
        for _mode, position, proof in pending:
            symbol = str(position["symbol"])
            if symbol not in without_minutes:
                continue
            references[symbol] = {"symbol": symbol, "reference_price": proof["price"],
                "reference_observed_at": None, "reference_session_date": trading_date.isoformat(),
                "exact_trade_time_known": False,
                "source_clock_basis": "official_daily_close_last_trade_time_unknown",
                "source": proof["source"], "source_path": proof["source_path"],
                "source_sha256": proof["source_sha256"], "provider_object_complete": False}
            pins.append({"path": proof["source_path"], "sha256": proof["source_sha256"]})
    close_at = datetime.combine(trading_date, time(13, 30), tzinfo=TAIPEI)
    staged = []
    for mode, position, proof in pending:
        symbol = str(position["symbol"])
        price = _finite(proof.get("price"))
        if price is None:
            raise ValueError(f"nontrade official close is invalid: {trading_date}/{symbol}")
        expense = None
        if int(position["signed_shares"]) < 0 and mode.get("research_short_limit_up_close_penalty_rate"):
            upper = _finite(position.get("upper_limit"))
            if upper is None:
                raise ValueError(f"nontrade research cost limit missing: {trading_date}/{symbol}")
            # A missing or inconsistent auction cannot establish source
            # capacity at the upper limit. Do not guess the 7% research cost.
            if math.isclose(price, upper, rel_tol=0.0, abs_tol=1e-8):
                raise ValueError(f"nontrade limit-up research cost capacity unknown: {trading_date}/{symbol}")
            targets = {symbol: {"price": price, "upper_limit": upper,
                                "official_close_evidence": proof}}
            context = _research_terminal_contexts_from_loaded(observed=close_at, targets=targets,
                limit_path=limit_path, limit_sha=limit_sha, bars=bars, coverage=coverage)[symbol]
            expense = engine._research_terminal_expense(mode, position, price=price, proof=proof,
                quote=context, effective_at=close_at)
        staged.append((mode, position, proof, references[symbol], expense))
    # Validate every source and research expense before any financial mutation.
    shares = 0
    for mode, position, proof, reference, expense in staged:
        quantity = abs(int(position["signed_shares"]))
        apply_nontrade_observation(engine, mode, position, day=trading_date, reference=reference,
                                   official_evidence=proof, research_close_expense=expense)
        shares += quantity
    return {"contract": NONTRADE_CONTRACT, "position_count": len(staged), "settled_shares": shares,
            "symbols": sorted(symbols), "source_pins": pins, "simulation_only": True,
            "official_daily_close_time_unknown_symbols": sorted(without_minutes),
            "simulated_fill": False, "broker_fill": False, "exchange_fill": False,
            "source_completeness_verified": False}


def _replay_historical_intraday(
    engine: TwDayTradeSimulationEngine,
    *,
    markets: list[str],
    bars: Mapping[str, Mapping[str, Mapping[str, float]]],
    trading_date: date,
    end_at: time = time(13, 30),
    terminal_close_quote_provider: Callable[[], Mapping[str, Mapping[str, Any]]] | None = None,
    before_completed_minute: Callable[[datetime], None] | None = None,
    research_source_context: Mapping[str, Any] | None = None,
    start_after_by_market: Mapping[str, datetime] | None = None,
) -> None:
    # 09:01 was already emitted atomically with the entry registration.  Every
    # following point is an exact right-labelled completed minute.
    session_open = datetime.combine(trading_date, time(9, 0), tzinfo=TAIPEI)
    final = datetime.combine(trading_date, end_at, tzinfo=TAIPEI)
    final_offset = int((final - session_open).total_seconds() // 60)
    for offset in range(2, final_offset + 1):
        observed = session_open + timedelta(minutes=offset)
        active_markets = [market for market in markets if start_after_by_market is None
            or (market in start_after_by_market
                and observed - timedelta(minutes=1) >= start_after_by_market[market])]
        if not active_markets:
            continue
        if observed.time() < time(13, 20):
            if before_completed_minute is not None:
                before_completed_minute(observed)
            for market in active_markets:
                _apply_historical_kbar_brackets(
                    engine,
                    market=market,
                    bars=bars,
                    observed=observed,
                    append_mark=False,
                )
                mode = engine.state["modes"][market]
                pending_quotes = _historical_pending_order_quotes(
                    mode,
                    bars,
                    observed=observed,
                )
                engine._retry_historical_minute_reduction_orders(  # noqa: SLF001
                    mode,
                    pending_quotes,
                    observed,
                )
                engine._retry_historical_minute_entry_orders(  # noqa: SLF001
                    mode,
                    pending_quotes,
                    observed,
                )
                engine._mark_mode(  # noqa: SLF001 - one mark after exits/entries
                    market,
                    observed,
                    _historical_minute_valuation_quotes(
                        mode,
                        bars,
                        observed=observed,
                    ),
                    append_history=True,
                )
                _require_provisional_research_nav(mode, observed)
            continue
        if observed.time() < time(13, 25):
            for market in active_markets:
                mode = engine.state["modes"][market]
                # Entry expiry is a clock event, not a quote/inventory event.
                # Even an empty exit quote batch must cancel its remainder.
                engine._retry_historical_minute_entry_orders(mode, {}, observed)
                if mode.get("historical_bracket_cross_assumption") == HISTORICAL_BRACKET_FULL_CROSS_CONTRACT:
                    # Keep already-armed stops active through the pre-auction
                    # exit window; ordinary 13:20/13:24 logic handles any
                    # remaining position after the bracket decision.
                    _apply_historical_kbar_brackets(engine, market=market, bars=bars,
                        observed=observed, append_mark=False, allow_take_profit=False)
                quotes = _eod_kbar_quotes(mode, bars, observed=observed)
                if observed.time() == time(13, 24) and mode.get("execution_realism_contract") == EXECUTION_REALISM_CONTRACT:
                    # The right-labelled 13:24 bar precedes the 13:24 market
                    # submission. Only its already-working passive order may
                    # fill here. The market leg consumes the 13:25 bar next.
                    engine._fill_crossed_exit_limits(mode, quotes, observed)
                    mode["force_exit_started_at"] = observed.isoformat(timespec="seconds")
                    engine._event("force_exit_started", recorded_at=observed, market=market)
                    for position in (mode.get("positions") or {}).values():
                        if int(position.get("signed_shares") or 0):
                            position["eod_limit_order_status"] = "cancelled_at_13_24"
                    engine._mark_mode(market, observed, quotes)
                    _require_provisional_research_nav(mode, observed)
                    continue
                engine.process_quotes(
                    quotes=quotes,
                    now=observed,
                    markets=[market],
                    persist=False,
                )
                _require_provisional_research_nav(mode, observed)
            continue
        # Attach the opted-in source close before the final mark, not after
        # margin conversion or a second 13:30 mark. Earlier minutes keep their
        # observed shared capacity. The source close makes no capacity claim.
        terminal_quotes = (
            terminal_close_quote_provider()
            if observed.time() == time(13, 30) and terminal_close_quote_provider else {}
        )
        for market in active_markets:
            mode = engine.state["modes"][market]
            quotes = _eod_kbar_quotes(mode, bars, observed=observed)
            for symbol, terminal_quote in terminal_quotes.items():
                if "session_close_evidence" in terminal_quote:
                    quotes.setdefault(symbol, {}).update({
                        "session_close_evidence": terminal_quote["session_close_evidence"]})
            if observed.time() == time(13, 30) and research_source_context and mode.get("research_short_limit_up_close_penalty_rate"):
                targets = {}
                for position in (mode.get("positions") or {}).values():
                    if int(position.get("signed_shares") or 0) >= 0:
                        continue
                    symbol = str(position.get("symbol") or "")
                    proof = (quotes.get(symbol) or {}).get("session_close_evidence") or {}
                    upper = _finite(position.get("upper_limit"))
                    price = _finite(proof.get("price"))
                    if symbol and upper is not None and price is not None and proof.get("source_path") and proof.get("source_sha256"):
                        targets[symbol] = {"price": price, "upper_limit": upper,
                                           "official_close_evidence": dict(proof)}
                contexts = _research_terminal_contexts_from_loaded(observed=observed, targets=targets,
                    limit_path=research_source_context["price_limit_path"],
                    limit_sha=research_source_context["price_limit_sha256"], bars=bars,
                    coverage=research_source_context["intraday_replay"])
                for symbol, context in contexts.items():
                    quotes.setdefault(symbol, {}).update({
                        "research_terminal_source_context": context["research_terminal_source_context"],
                        "research_closing_minute_evidence": context["research_closing_minute_evidence"]})
            if observed.time() == time(13, 25) and mode.get("execution_realism_contract") == EXECUTION_REALISM_CONTRACT:
                # Counterfactual completed 13:24–13:25 continuous interval,
                # distinct from a live market order submitted during auction.
                engine._force_exit(market, mode, quotes, observed)
            engine.process_quotes(
                quotes=quotes,
                now=observed, markets=[market], persist=False,
            )
            _require_provisional_research_nav(mode, observed)


def _retained_prior_paper_fills(
    source_ledger_dir: Path,
    *,
    pinned_signal_keys: set[tuple[str, str]],
    end_date: date,
) -> tuple[dict[tuple[str, str, str], dict[str, Any]], dict[str, Any]]:
    """Read only previously recorded paper entry fills; never infer broker fills."""

    path = source_ledger_dir / "fills.jsonl"
    if not path.is_file():
        raise FileNotFoundError(path)
    grouped: dict[tuple[str, str, str], dict[str, Any]] = {}
    with open_paper_journal(path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            if not line.endswith("\n"):
                break  # active writer's incomplete last line is not a record
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{line_number}: malformed paper fill") from exc
            session = str(row.get("session_date") or "")
            market = str(row.get("market") or "")
            symbol = str(row.get("symbol") or "")
            if (session, market) not in pinned_signal_keys or not symbol:
                continue
            if row.get("purpose") != "entry" or row.get("simulation_only") is not True:
                continue
            fill_at = datetime.fromisoformat(str(row.get("fill_at")))
            if (fill_at.utcoffset() != timedelta(hours=8)
                    or fill_at.date().isoformat() != session or fill_at.date() > end_date
                    or not time(9, 0) <= fill_at.timetz().replace(tzinfo=None) <= time(9, 1)):
                raise ValueError(f"{path}:{line_number}: invalid prior paper fill clock")
            price = _finite(row.get("price"))
            quantity = int(row.get("quantity") or 0)
            if price is None or price <= 0 or quantity <= 0:
                raise ValueError(f"{path}:{line_number}: invalid prior paper fill price/quantity")
            key = (session, market, symbol)
            current = grouped.setdefault(key, {
                "fill_at": fill_at.isoformat(timespec="seconds"),
                "priced_shares": 0.0,
                "original_paper_quantity": 0,
                "entry_price_source": str(row.get("entry_price_source") or "retained_prior_paper_fill"),
                "source_order_ids": [],
                "source_record_sha256": [],
            })
            current["priced_shares"] += price * quantity
            current["original_paper_quantity"] += quantity
            current["source_order_ids"].append(str(row.get("order_id") or ""))
            current["source_record_sha256"].append(hashlib.sha256(line.encode("utf-8")).hexdigest())
            if fill_at.isoformat(timespec="seconds") < current["fill_at"]:
                current["fill_at"] = fill_at.isoformat(timespec="seconds")
    for current in grouped.values():
        current["price"] = current.pop("priced_shares") / current["original_paper_quantity"]
    return grouped, {
        "source": str(path),
        "source_size_bytes_at_read_end": path.stat().st_size,
        "matched_symbol_sessions": len(grouped),
        "prior_0900_symbol_sessions": sum(
            str(row["fill_at"])[11:16] == "09:00" for row in grouped.values()
        ),
        "claim": "retained local paper fills only; no Shioaji broker-deal inference",
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--markets-dir", type=Path, default=Path("services/discord_bot/markets")
    )
    parser.add_argument(
        "--only-market",
        action="append",
        default=[],
        help="Replay only this pinned market ID into an isolated state root; repeatable.",
    )
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--preflight-only", action="store_true",
                        help="Validate all selected signal artifacts without building a paper ledger.")
    parser.add_argument("--inspect-disabled-research-accounting", action="store_true",
                        help="Read-only source preflight for one disabled research-cost mode; never permits replay or live execution.")
    parser.add_argument("--provisional-disabled-research-replay", action="store_true",
                        help="User-authorized isolated current-year replay; unknown bars cannot create trades and output remains provisional.")
    parser.add_argument("--provisional-nontrade-accounting", action="store_true",
                        help="Separately authorized non-execution book settlement using pinned last observed minute; never creates an order or fill.")
    parser.add_argument("--provisional-bracket-full-on-cross", action="store_true",
                        help="Assume a complete paper stop/profit exit only after a positive-volume minute strictly crosses its trigger; never claims exchange depth or fills.")
    parser.add_argument("--provisional-official-open-fallback", action="store_true",
                        help="For missing 09:01 price/volume only, assume a full paper entry at the pinned daily open; actual first-trade time and liquidity remain unknown.")
    parser.add_argument("--provisional-official-close-reference", action="store_true",
                        help="For a remaining position without any verified minute, permit pinned positive-volume daily close as a nontrade book assumption with unknown trade time.")
    parser.add_argument("--preflight-market-config", type=Path,
                        help="Exact candidate config for read-only research inspection; selector remains in its original location.")
    parser.add_argument("--preflight-output", type=Path,
                        help="Optional durable source-only preflight receipt, outside the live ledger.")
    parser.add_argument("--terminal-close-unlimited", action="store_true",
                        help="User-authorized paper close at official 13:30 price; no capacity or broker-fill claim.")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--signal-root", type=Path, help="Isolated candidate signals, with one subdirectory per stable market ID.")
    parser.add_argument("--missing-signal-root", type=Path,
                        help="Supplement only absent source-ledger session IDs from isolated per-market counterfactual signals; retained decisions and artifact pins are unchanged.")
    parser.add_argument("--supplemental-price-limit-dir", type=Path,
                        help="Receipt-backed historical limits only when the canonical dated file is absent.")
    parser.add_argument(
        "--single-market-signal-dir",
        type=Path,
        help="Exact isolated signal directory when --only-market selects one mode.",
    )
    parser.add_argument("--local-only", action="store_true", help="Audit retained minute evidence without broker login or historical quota use.")
    parser.add_argument("--accepted-repair-manifest", action="append", type=Path, default=[],
                        help="Explicit applied, source-pinned repair receipt resolving original/repaired registrations; never choose the newest signal implicitly.")
    parser.add_argument(
        "--price-limit-dir",
        type=Path,
        default=Path("artifacts/live/tw_price_limits"),
    )
    parser.add_argument(
        "--twse-daily-ohlcv-path",
        type=Path,
        default=DEFAULT_TWSE_DAILY_OHLCV_PATH,
    )
    parser.add_argument(
        "--tw-public-dir",
        type=Path,
        default=Path("/srv/stockagent-live/data_tw_public"),
        help="Receipt-verified public-data root that owns the TAIEX session calendar.",
    )
    parser.add_argument(
        "--tpex-daily-ohlcv-path",
        type=Path,
        default=DEFAULT_TPEX_DAILY_OHLCV_PATH,
    )
    parser.add_argument(
        "--benchmark-state-source",
        type=Path,
        help=(
            "Retain the existing read-only 0050, 2330, and TX benchmark ledger "
            "so it can be rebased to the replay start without resetting live continuity."
        ),
    )
    parser.add_argument(
        "--source-ledger-dir",
        type=Path,
        help=(
            "Pin every replayed date/mode to the signal_id recorded in this source "
            "ledger, so an execution-only rebuild cannot silently switch signals."
        ),
    )
    parser.add_argument(
        "--allow-unpinned-market",
        action="append",
        default=[],
        help=(
            "Explicit add-mode migration exception: discover signals only for this "
            "new market while every pre-existing date/mode remains pinned to "
            "--source-ledger-dir. Repeatable."
        ),
    )
    parser.add_argument(
        "--replace-signal-market",
        action="append",
        default=[],
        help=(
            "Explicit strategy-replacement exception: discard the source-ledger "
            "signal pins for this existing stable market ID and discover its "
            "signals from the currently resolved deployment output. Every other "
            "date/mode remains pinned. Requires --source-ledger-dir. Repeatable."
        ),
    )
    parser.add_argument(
        "--benchmark-history-source",
        type=Path,
        help=(
            "Read-only benchmark_history.json to retain in the replay candidate. "
            "Defaults to SOURCE_LEDGER_DIR/benchmark_history.json when present."
        ),
    )
    parser.add_argument(
        "--historical-book-root",
        type=Path,
        help=(
            "Reuse retained per-date historical entry-book parquet files instead of "
            "starting any new Shioaji historical Tick requests."
        ),
    )
    parser.add_argument(
        "--minute-data-root",
        action="append",
        type=Path,
        default=[],
        help=(
            "Local canonical minute-data root checked before any 09:01 price "
            "Shioaji query; repeat for multiple roots."
        ),
    )
    parser.add_argument(
        "--include-disabled",
        action="store_true",
        help=(
            "Include disabled day-trade modes for an explicit forensic rebuild. "
            "The default rebuilds enabled modes only."
        ),
    )
    parser.add_argument(
        "--replay-intraday-kbars",
        action="store_true",
        help=(
            "Replay the retained right-labelled 1m OHLCV path: conservative "
            "stop-before-profit bracket ordering through 13:19, a replay-only "
            "13:20 passive-price proxy, 13:24 market submission executed from "
            "the right-labelled 13:25 minute, then observed 13:30 auction volume. "
            "Unfilled delivery obligations remain visible. The proxy is never "
            "labelled as an executable historical Bid/Ask."
        ),
    )
    entry_policy = parser.add_mutually_exclusive_group()
    entry_policy.add_argument(
        "--allow-adverse-tick-fallback",
        action="store_true",
        help=(
            "Explicitly authorize the historical hybrid contract: use the first "
            "Shioaji best ask/bid in the 09:00 minute when present, otherwise "
            "fill at the official open moved one adverse legal tick."
        ),
    )
    entry_policy.add_argument(
        "--paper-market-at-best",
        action="store_true",
        help=(
            "Use the active paper-market-order contract: fill every legal whole-lot "
            "request at the first retained 09:00 best ask/bid, ignoring displayed "
            "depth as a quantity cap; use one adverse open tick only when that side "
            "has no retained best quote. This is simulation-only and makes no "
            "exchange-fill claim."
        ),
    )
    entry_policy.add_argument(
        "--historical-full-fill-0901",
        action="store_true",
        help=(
            "Isolated retrospective scenario: preserve a retained paper fill's "
            "time/price where one exists; otherwise fill the legal NAV-funded "
            "target at a source-backed 09:01 minute price without a volume cap. "
            "Never changes the live ledger or claims a Shioaji deal."
        ),
    )
    parser.add_argument(
        "--assume-margin-conversion", action="store_true",
        help="Assume every unfilled residual can convert to margin and rebalance inventory to the next daily target; costs use configured stress rates, not broker availability.",
    )
    parser.add_argument("--assume-odd-lot-board-price", action="store_true",
                        help="User-authorized paper assumption: converted odd shares execute at sourced regular-board prices, not observed odd-lot fills.")
    parser.add_argument("--margin-action-data-dir", type=Path,
                        help="Explicit dated execution-action workspace, separate from model features.")
    parser.add_argument(
        "--max-shioaji-traffic-fraction",
        type=float,
        default=0.90,
        help=(
            "Stop historical Tick queries when Shioaji usage reaches this fraction; "
            "remaining actionable rows use the explicitly authorized fallback."
        ),
    )
    current_open = parser.add_mutually_exclusive_group()
    current_open.add_argument(
        "--fetch-current-open",
        action="store_true",
        help=(
            "Fetch today's actual session-open fields from Shioaji snapshots. "
            "Required when rebuilding an unclosed current session."
        ),
    )
    current_open.add_argument(
        "--current-open-path",
        type=Path,
        help=(
            "Reuse a retained same-session Shioaji open snapshot parquet instead "
            "of consuming more quote requests."
        ),
    )
    current_open.add_argument(
        "--reuse-retained-signal-open",
        action="store_true",
        help=(
            "Reuse the observed same-session open_price fields and provenance "
            "already retained in today's live signal artifacts."
        ),
    )
    parser.add_argument(
        "--include-current-open-session",
        action="store_true",
        help=(
            "Append Taipei today to the completed official calendar only for an "
            "already-open session. Requires retained same-session signals/open "
            "prices and exact current eligibility; the session remains open."
        ),
    )
    return parser


def _require_completed_full_replay_window(*, end: date, current: datetime,
                                          include_current_open_session: bool) -> None:
    # Today is historical only after the source-maintenance window. The
    # receipt-verified completed calendar and official prices are still checked
    # below; the wall clock alone never admits a completed session.
    if (include_current_open_session or end > current.date()
            or (end == current.date()
                and current.timetz().replace(tzinfo=None) < time(14, 31))):
        raise ValueError("--historical-full-fill-0901 accepts completed sessions only; today's open session is not historical")


def main() -> None:
    args = build_parser().parse_args()
    start = date.fromisoformat(args.start_date)
    end = date.fromisoformat(args.end_date)
    if start > end:
        raise ValueError("--start-date must not be after --end-date")
    if args.inspect_disabled_research_accounting and not (
            args.preflight_only and args.local_only and args.include_disabled
            and len(args.only_market) == 1 and args.preflight_market_config is not None):
        raise ValueError("research accounting inspection requires --preflight-only, --local-only, --include-disabled and one --only-market")
    if args.inspect_disabled_research_accounting and args.provisional_disabled_research_replay:
        raise ValueError("research preflight and provisional replay are distinct")
    if args.provisional_nontrade_accounting and not args.provisional_disabled_research_replay:
        raise ValueError("nontrade accounting requires the isolated provisional research replay")
    if args.provisional_bracket_full_on_cross and not args.provisional_disabled_research_replay:
        raise ValueError("full-on-cross brackets require the isolated provisional research replay")
    if args.provisional_official_open_fallback and not args.provisional_disabled_research_replay:
        raise ValueError("official-open fallback requires the isolated provisional research replay")
    if args.provisional_official_close_reference and not (
            args.provisional_disabled_research_replay and args.provisional_nontrade_accounting):
        raise ValueError("official-close reference requires isolated nontrade accounting")
    if args.provisional_disabled_research_replay and not (
            not args.preflight_only and args.local_only and args.include_disabled
            and args.replay_intraday_kbars and len(args.only_market) == 1
            and args.preflight_market_config is not None and args.single_market_signal_dir is not None
            and not args.include_current_open_session and not args.historical_full_fill_0901
            and not args.paper_market_at_best and not args.allow_adverse_tick_fallback
            and not args.assume_margin_conversion and not args.assume_odd_lot_board_price
            and args.source_ledger_dir is None):
        raise ValueError("provisional research replay requires one disabled candidate, local minute evidence and an isolated completed-session ledger")
    if args.provisional_disabled_research_replay:
        from stockagent.live.tw_day_trade_research_candidates import research_session_is_completed
        current = datetime.now(TAIPEI)
        if (start.year != current.year or end.year != start.year
                or not research_session_is_completed(end, current)):
            raise ValueError("provisional research replay is limited to completed dates in the current Taipei year")
    if args.preflight_market_config is not None and not (
            args.inspect_disabled_research_accounting or args.provisional_disabled_research_replay):
        raise ValueError("--preflight-market-config is limited to disabled research accounting inspection")
    if args.missing_signal_root is not None and (
            args.source_ledger_dir is None or args.signal_root is not None
            or args.single_market_signal_dir is not None):
        raise ValueError("--missing-signal-root requires --source-ledger-dir and cannot replace signal roots")
    if args.historical_full_fill_0901:
        _require_completed_full_replay_window(end=end, current=datetime.now(TAIPEI),
            include_current_open_session=args.include_current_open_session)
    if args.historical_full_fill_0901 and not args.replay_intraday_kbars:
        raise ValueError("--historical-full-fill-0901 requires --replay-intraday-kbars")
    state_dir = args.state_dir.resolve()
    if args.inspect_disabled_research_accounting or args.provisional_disabled_research_replay:
        live_root = (REPO_ROOT / "artifacts/live/tw_day_trade_simulation").resolve()
        if (state_dir == live_root or live_root in state_dir.parents or state_dir in live_root.parents):
            raise ValueError("research source inspection must be outside the live ledger")
        if args.preflight_output and not args.preflight_output.resolve().is_relative_to(state_dir):
            raise ValueError("research source inspection receipt must stay in its isolated state directory")
    if state_dir.exists() and any(state_dir.iterdir()):
        raise RuntimeError(f"refusing non-empty rebuild target: {state_dir}")
    minute_data_roots = tuple(
        path.resolve()
        for path in (args.minute_data_root or list(DEFAULT_MINUTE_DATA_ROOTS))
    )

    specs, live_configs, errors = _mode_specs(
        args.markets_dir,
        include_disabled=bool(args.include_disabled),
        research_accounting_preflight_only=bool(args.inspect_disabled_research_accounting),
        isolated_provisional_research_replay=bool(args.provisional_disabled_research_replay),
        preflight_market_config=args.preflight_market_config,
    )
    if args.only_market:
        requested_markets = set(args.only_market)
        available_markets = {spec.market for spec in specs}
        missing_markets = sorted(requested_markets - available_markets)
        if missing_markets:
            raise ValueError(f"requested replay market is not configured: {missing_markets}")
        specs = [spec for spec in specs if spec.market in requested_markets]
        live_configs = {key: value for key, value in live_configs.items() if key in requested_markets}
        errors = {key: value for key, value in errors.items() if key in requested_markets}
    if errors:
        raise RuntimeError(f"mode configuration errors: {errors}")
    if not specs:
        raise RuntimeError("no enabled day-trade simulation modes")
    if args.single_market_signal_dir is not None:
        if args.signal_root is not None or len(specs) != 1 or not args.only_market:
            raise ValueError(
                "--single-market-signal-dir requires exactly one --only-market "
                "and cannot be combined with --signal-root"
            )
        specs = [
            replace(specs[0], live_output_dir=args.single_market_signal_dir.resolve())
        ]
    if args.signal_root is not None:
        specs = [replace(spec, live_output_dir=args.signal_root.resolve() / spec.market) for spec in specs]
    if args.assume_margin_conversion:
        specs = [replace(spec, residual_margin_conversion=True) for spec in specs]
    if args.terminal_close_unlimited:
        specs = [replace(spec, terminal_liquidation_unlimited_capacity=True) for spec in specs]
    if args.assume_odd_lot_board_price:
        from stockagent.live.tw_share_replacement import ODD_LOT_BOARD_PRICE
        specs = [replace(spec, odd_lot_execution_policy=ODD_LOT_BOARD_PRICE) for spec in specs]
    if args.margin_action_data_dir is not None:
        reference = args.margin_action_data_dir.resolve() / "tw_corporate_action_reference.parquet"
        specs = [replace(spec, margin_corporate_action_reference_path=reference) for spec in specs]
    if args.preflight_only:
        # Source inspection must not change the live execution contract. In
        # particular progressive specs cannot be coerced into a single-signal
        # historical execution policy merely to verify their source artifacts.
        pass
    elif args.paper_market_at_best:
        specs = [
            replace(
                spec,
                entry_fill_policy=ENTRY_FILL_POLICY_MARKET_AT_BEST_ELSE_OPEN_TICK,
                entry_price_offset_ticks=1,
            )
            for spec in specs
        ]
    elif args.allow_adverse_tick_fallback:
        specs = [
            replace(
                spec,
                entry_fill_policy=ENTRY_FILL_POLICY_CAUSAL_BOOK_ELSE_OPEN_TICK,
                entry_price_offset_ticks=1,
            )
            for spec in specs
        ]
    else:
        # Historical/missed-opening reconstruction is deliberately different
        # from the live runner. It sizes from the official 09:00 open and
        # executes from the source-backed right-labelled 09:01 minute price.
        specs = [
            replace(
                spec,
                entry_fill_policy=ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
                entry_price_offset_ticks=0,
                historical_full_fill_at_0901=bool(args.historical_full_fill_0901),
                signal_update_policy=("opening_once_v1" if args.provisional_disabled_research_replay
                                      else spec.signal_update_policy),
                historical_counterfactual_provisional=bool(args.provisional_disabled_research_replay),
                historical_bracket_full_on_cross=bool(args.provisional_bracket_full_on_cross),
                historical_open_price_fallback=bool(args.provisional_official_open_fallback),
            )
            for spec in specs
        ]
    specs_by_market = {spec.market: spec for spec in specs}
    twse_daily_ohlcv_path = args.twse_daily_ohlcv_path.resolve()
    tpex_daily_ohlcv_path = args.tpex_daily_ohlcv_path.resolve()
    for official_path in (twse_daily_ohlcv_path, tpex_daily_ohlcv_path):
        if not official_path.is_file():
            raise FileNotFoundError(official_path)
    current = datetime.now(TAIPEI)
    current_session_appended = False
    calendar_end = end
    if args.include_current_open_session:
        today = current.date()
        wall_time = current.timetz().replace(tzinfo=None)
        if end != today or today < start:
            raise ValueError(
                "--include-current-open-session requires --end-date to equal Taipei today"
            )
        if today.weekday() >= 5 or not (time(9, 1) <= wall_time < time(13, 30)):
            raise ValueError(
                "--include-current-open-session is valid only during an open weekday session"
            )
        if not args.reuse_retained_signal_open:
            raise ValueError(
                "--include-current-open-session requires --reuse-retained-signal-open"
            )
        current_limit_path = (
            args.price_limit_dir / f"{today.isoformat()}.parquet"
        ).resolve()
        if not current_limit_path.is_file():
            raise FileNotFoundError(current_limit_path)
        # The receipt-verified TAIEX calendar deliberately contains completed
        # sessions only.  Validate that authority through the prior day first;
        # the still-open current session is admitted separately below from its
        # retained signal/open, price-limit, and exact eligibility evidence.
        calendar_end = end - timedelta(days=1)
    official_sessions, official_calendar_sha256 = _validated_taiex_session_dates(
        args.tw_public_dir.resolve(), start, calendar_end
    )
    if args.historical_full_fill_0901 and end not in official_sessions:
        raise ValueError("full 09:01 replay end is not a receipt-verified completed session")
    if args.include_current_open_session:
        today = current.date()
        official_sessions = set(official_sessions)
        official_sessions.add(today)
        current_session_appended = True
    (
        lifecycle_liquidations_by_session,
        lifecycle_liquidation_provenance,
    ) = _known_delisting_last_session_liquidations(
        args.tw_public_dir.resolve(),
        official_sessions=set(official_sessions),
    )
    source_signal_ids: dict[tuple[str, str], str] = {}
    source_signal_artifacts: dict[tuple[str, str], dict[str, str]] = {}
    source_ledger_provenance: dict[str, Any] | None = None
    if args.source_ledger_dir is not None:
        source_signal_ids, source_ledger_provenance = _source_ledger_signal_ids(
            args.source_ledger_dir.resolve(),
            start_date=start,
            end_date=end,
            accepted_repair_manifests=tuple(args.accepted_repair_manifest),
            selected_markets=set(specs_by_market),
        )
        expected_signal_keys = {
            (day.isoformat(), spec.market)
            for day in official_sessions
            for spec in specs
        }
        allowed_unpinned_markets = {
            str(value).strip()
            for value in args.allow_unpinned_market
            if str(value).strip()
        }
        replacement_signal_markets = {
            str(value).strip()
            for value in args.replace_signal_market
            if str(value).strip()
        }
        source_signal_ids, pin_provenance = _resolve_source_signal_pins(
            source_signal_ids,
            expected_signal_keys=expected_signal_keys,
            known_markets=set(specs_by_market),
            allowed_unpinned_markets=allowed_unpinned_markets,
            replacement_signal_markets=replacement_signal_markets,
        )
        source_ledger_provenance = {
            **(source_ledger_provenance or {}),
            **pin_provenance,
        }
        # Replacement/addition exceptions have already removed their old IDs;
        # only unchanged accepted signals are eligible for artifact pinning.
        if args.signal_root is None:
            source_signal_artifacts = _source_ledger_signal_artifacts(
                args.source_ledger_dir.resolve(),
                {key: value for key, value in source_signal_ids.items()
                 if key in expected_signal_keys},
                accepted_repair_manifests=tuple(args.accepted_repair_manifest),
            )
            for (session, market), proof in source_signal_artifacts.items():
                _validate_replay_policy_summary(
                    specs_by_market[market], date.fromisoformat(session),
                    json.loads(Path(proof["summary_path"]).read_text(encoding="utf-8")),
                )
            source_ledger_provenance["artifact_pins"] = [
                {"session_date": key[0], "market": key[1],
                 "signal_id": source_signal_ids[key], **proof}
                for key, proof in sorted(source_signal_artifacts.items())
            ]
    elif args.allow_unpinned_market or args.replace_signal_market:
        raise ValueError(
            "--allow-unpinned-market and --replace-signal-market require "
            "--source-ledger-dir"
        )
    preflight = _preflight_replay_signals(
        specs, set(official_sessions), source_signal_ids=source_signal_ids,
        source_signal_artifacts=source_signal_artifacts, missing_signal_root=args.missing_signal_root)
    preflight_output = (args.preflight_output.resolve() if args.preflight_output else
                        None if args.preflight_only else state_dir / "signal_preflight.json")
    if preflight_output is not None:
        if args.source_ledger_dir is not None and preflight_output.is_relative_to(args.source_ledger_dir.resolve()):
            raise ValueError("preflight output must not write into the source ledger")
        _atomic_json(preflight_output, preflight)
    print(json.dumps({key: value for key, value in preflight.items() if key != "artifacts"}, ensure_ascii=False), flush=True)
    if preflight["failures"]:
        raise ValueError(f"signal preflight rejected {len(preflight['failures'])} artifacts")
    if args.preflight_only:
        return
    preflight_artifacts = {(row["session_date"], row["market"]): row for row in preflight["artifacts"]}
    source_signal_artifacts = {**source_signal_artifacts, **preflight_artifacts}
    engine = TwDayTradeSimulationEngine(state_dir)
    prior_paper_fills: dict[tuple[str, str, str], dict[str, Any]] = {}
    prior_paper_fill_provenance: dict[str, Any] | None = None
    if args.historical_full_fill_0901:
        if args.source_ledger_dir is None:
            raise ValueError("--historical-full-fill-0901 requires --source-ledger-dir")
        prior_paper_fills, prior_paper_fill_provenance = _retained_prior_paper_fills(
            args.source_ledger_dir.resolve(),
            # An isolated addition has no prior fills. Do not import another
            # mode's paper prices merely because its pins share the source
            # ledger; only the explicitly replayed scope can retain a fill.
            pinned_signal_keys={key for key in source_signal_ids
                                if key[1] in specs_by_market},
            end_date=end,
        )
        manifest_path = state_dir / "prior_paper_fills.json"
        _atomic_json(
            manifest_path,
            {"schema_version": 1, "source": str(args.source_ledger_dir.resolve() / "fills.jsonl"),
             "fills": {"|".join(key): value for key, value in sorted(prior_paper_fills.items())}},
        )
        prior_paper_fill_provenance["candidate_manifest"] = str(manifest_path)
        prior_paper_fill_provenance["candidate_manifest_sha256"] = _sha256(manifest_path)
    benchmark_state_provenance: dict[str, Any] | None = None
    if args.benchmark_state_source is not None:
        benchmark_state_path = args.benchmark_state_source.resolve()
        benchmark_state_raw = benchmark_state_path.read_bytes()
        benchmark_state_payload = json.loads(benchmark_state_raw)
        benchmarks = benchmark_state_payload.get("benchmarks") or {}
        required_benchmark_ids = {
            "benchmark_0050",
            "benchmark_2330",
            "benchmark_tx_continuous",
        }
        if not required_benchmark_ids.issubset(benchmarks):
            raise ValueError(
                "benchmark state source is incomplete: "
                f"{sorted(required_benchmark_ids - set(benchmarks))}"
            )
        engine.state["benchmarks"] = json.loads(json.dumps(benchmarks))
        benchmark_state_provenance = {
            "path": str(benchmark_state_path),
            "sha256": hashlib.sha256(benchmark_state_raw).hexdigest(),
            "benchmark_ids": sorted(benchmarks),
            "source_updated_at": benchmark_state_payload.get("updated_at"),
        }
    benchmark_history_path = args.benchmark_history_source
    if benchmark_history_path is None and args.source_ledger_dir is not None:
        inferred_history = args.source_ledger_dir.resolve() / "benchmark_history.json"
        if inferred_history.is_file():
            benchmark_history_path = inferred_history
    benchmark_history_provenance = (
        _retain_benchmark_history(benchmark_history_path, state_dir)
        if benchmark_history_path is not None
        else None
    )
    paper_market_at_best = bool(args.paper_market_at_best)
    official_open_at_0901 = bool(specs) and all(
        spec.entry_fill_policy == ENTRY_FILL_POLICY_OFFICIAL_OPEN_AT_0901
        for spec in specs
    )
    minute_price_at_0901 = bool(specs) and all(
        spec.entry_fill_policy == ENTRY_FILL_POLICY_0901_MINUTE_PRICE
        for spec in specs
    )
    replay_entry_contract = (
        (REPLAY_FILL_CONTRACT_0901_FULL_COUNTERFACTUAL
         if args.historical_full_fill_0901
         else REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE)
        if minute_price_at_0901
        else "retrospective_official_session_open_at_09_01_counterfactual"
        if official_open_at_0901
        else "retrospective_historical_best_quote_market_else_adverse_open_tick_counterfactual"
        if paper_market_at_best
        else "retrospective_historical_best_quote_else_adverse_open_tick_counterfactual"
        if bool(args.allow_adverse_tick_fallback)
        else "retrospective_observed_best_quote_counterfactual"
    )
    receipt: dict[str, Any] = {
        "schema_version": 3,
        "created_at": current.isoformat(timespec="seconds"),
        "producer_code_sha256": _sha256(Path(__file__).resolve()),
        "simulation_engine_code_sha256": _sha256(Path(sys.modules[TwDayTradeSimulationEngine.__module__].__file__).resolve()),
        "simulation_only": True,
        "production_order_possible": False,
        **({"provisional_minute_source_coverage": True,
            "historical_decision_policy": "single_counterfactual_open_not_published_revision_replay_v1",
            "publication_authorized": False} if args.provisional_disabled_research_replay else {}),
        **({"historical_bracket_cross_assumption": HISTORICAL_BRACKET_FULL_CROSS_CONTRACT}
           if args.provisional_bracket_full_on_cross else {}),
        **({"historical_open_fallback_assumption": HISTORICAL_OPEN_FALLBACK_CONTRACT,
            "historical_open_fallback_disclosure": "official daily open may be first traded after 09:01; timestamp and full quantity are paper assumptions, not observed fills"}
           if args.provisional_official_open_fallback else {}),
        **({"official_daily_close_reference_when_minute_missing": True}
           if args.provisional_official_close_reference else {}),
        "prior_paper_fill_provenance": prior_paper_fill_provenance,
        "replay_contract": {
            "order_price_contract_version": TW_ORDER_PRICE_CONTRACT_VERSION,
            "entry_price_guard_contract": ENTRY_PRICE_GUARD_CONTRACT,
            "entry_price_guard": "entry strictly inside original TP/SL; equal/outside skips additions, never reductions",
            "entry": replay_entry_contract,
            "residual": MARGIN_CARRY_CONTRACT if all(s.residual_margin_conversion for s in specs) else "unresolved_delivery_obligation",
            "odd_lot_execution_policy": specs[0].odd_lot_execution_policy,
            "entry_price": (
                "observed 09:01 price and volume when available; otherwise a pinned official daily open is assumed at 09:01 with no evidence of the first trade time or executable liquidity"
                if args.provisional_official_open_fallback
                else
                "existing local paper entry fills retain their original price and "
                "time, with the full legal NAV-funded target attributed to that "
                "counterfactual; symbols without a prior paper fill use the "
                "source-backed right-labelled 09:01 minute price with positive "
                "observed volume; missing both fails closed"
                if args.historical_full_fill_0901
                else
                "the official 09:00 open is used only for inference/sizing and every "
                "direction executes at the source-backed right-labelled 09:01 minute "
                "price (VWAP, otherwise that bar's Close); a missing tick is not a "
                "no-fill rule, while a missing bar fails closed without open-fill, "
                "carried last, Bid/Ask, or adverse-tick substitution"
                if minute_price_at_0901
                else "every direction uses the official session open and missing opens "
                "fail closed without Bid/Ask, last-price, or adverse-tick substitution"
                if official_open_at_0901
                else "market buy/cover uses first historical best ask in the 09:00 minute; "
                "market sell/short uses first historical best bid; missing required "
                "side uses official session open moved one adverse legal tick"
            ),
            "entry_liquidity": (
                "observed minute volume cap when available; otherwise full NAV-funded whole-lot paper quantity is assumed without depth or fill evidence"
                if args.provisional_official_open_fallback
                else
                "full legal NAV-funded target at prior paper fill or 09:01 price; "
                "no observed-liquidity, exchange-fill, or broker-deal claim"
                if args.historical_full_fill_0901
                else
                "frozen signed target swept from 09:01 through completed minutes, "
                "reductions before additions, with one shared 50pct whole-lot "
                "volume budget per symbol/minute and session NAV including entry "
                "charges; no exchange-fill or queue claim"
                if minute_price_at_0901
                else
                "complete independently legal whole-lot paper quantity at the official "
                "open without any exchange-fill or queue claim"
                if official_open_at_0901
                else "complete requested paper quantity at the observed historical best "
                "quote without an exchange-depth claim; adverse one-tick fallback "
                "when that side is absent"
                if paper_market_at_best
                else "historical best quote consumes only its recorded level-one "
                "displayed lots; adverse one-tick fallback is counterfactual "
                "unbounded and makes no exchange or broker fill claim"
            ),
            "whole_lot_execution": (
                "each symbol is executed independently after eligibility, legal-price, "
                "whole-lot, and available-liquidity constraints; pro-rata board-lot "
                "reduction only when the total exceeds NAV; no direction balancing"
            ),
            "completed_session_exit": (
                "13:20 passive proxy; 13:24 market submission uses right-labelled 13:25 VWAP; "
                "13:30 full deliverable residual at evidenced official close without capacity; paper assumption only"
                if all(s.terminal_liquidation_unlimited_capacity for s in specs)
                else
                "retained right-labelled one-minute OHLCV exit schedule; when a "
                "trade bar exists, complete the paper target at its proxy price "
                "without a liquidity or broker-fill claim; missing bars retain residuals"
                if args.historical_full_fill_0901 and args.replay_intraday_kbars
                else
                "13:20 passive proxy; 13:24 market submission uses right-labelled 13:25 VWAP; "
                "13:30 observed auction volume only; unfilled delivery obligations retained"
                if args.replay_intraday_kbars
                else "official daily close"
            ),
            "terminal_close_contract": (
                TERMINAL_CLOSE_UNLIMITED_CONTRACT
                if all(s.terminal_liquidation_unlimited_capacity for s in specs) else None
            ),
            **({"research_close_penalty_by_market_v1": {
                s.market: float(s.research_short_limit_up_close_penalty_rate)
                for s in specs if s.research_short_limit_up_close_penalty_rate}}
                if any(s.research_short_limit_up_close_penalty_rate for s in specs) else {}),
            "intraday_path": (
                "retained right-labelled 1m OHLCV; stop-before-profit; full target "
                "only on positive-trade bars; no executable Bid/Ask or liquidity claim"
                if args.historical_full_fill_0901 and args.replay_intraday_kbars
                else
                "retained right-labelled 1m OHLCV; stop-before-profit for same-minute ambiguity; 50pct minute-volume capacity; no executable Bid/Ask claim"
                if args.replay_intraday_kbars
                else "not reconstructed; daily-limit bracket ordering is not inferred from OHLC"
            ),
            "current_session": "left open for ordinary live quote service",
            "recorded_entry_time": "09:01:00 Asia/Taipei for every replayed session",
            "historical_quote_window": (
                "09:00:00-09:00:59 Asia/Taipei, right-labelled 09:01"
                if minute_price_at_0901
                else "not used by official-open execution"
                if official_open_at_0901
                else "09:00:00-09:00:59 Asia/Taipei"
            ),
            "source_signal_time": "retained separately for provenance",
        },
        "state_dir": str(state_dir),
        "missing_signal_root": str(args.missing_signal_root.resolve()) if args.missing_signal_root else None,
        "supplemental_price_limit_dir": str(args.supplemental_price_limit_dir.resolve()) if args.supplemental_price_limit_dir else None,
        "source_signal_ledger": source_ledger_provenance,
        "signal_preflight": {"path": str(preflight_output), "sha256": _sha256(preflight_output),
                             "accepted_signals": preflight["accepted_signals"]},
        "retained_benchmark_state": benchmark_state_provenance,
        "retained_benchmark_history": benchmark_history_provenance,
        "official_daily_aggregate_sources": {
            "twse": {
                "path": str(twse_daily_ohlcv_path),
                "sha256": _sha256(twse_daily_ohlcv_path),
            },
            "tpex": {
                "path": str(tpex_daily_ohlcv_path),
                "sha256": _sha256(tpex_daily_ohlcv_path),
            },
        },
        "official_session_calendar": {
            "path": str(
                (args.tw_public_dir.resolve() / "twse_taiex_ohlc.parquet")
            ),
            "sha256": official_calendar_sha256,
            "session_count": len(official_sessions),
            "start_date": min(official_sessions).isoformat(),
            "end_date": max(official_sessions).isoformat(),
            "current_open_session_appended": current_session_appended,
            "current_open_session_source": (
                "same_session_price_limit_plus_retained_signal_open_plus_exact_eligibility"
                if current_session_appended
                else None
            ),
        },
        "lifecycle_liquidation_source": lifecycle_liquidation_provenance,
        "skipped_sessions": [],
        "sessions": [],
    }

    day = start
    while day <= end:
        if day not in official_sessions:
            receipt["skipped_sessions"].append(
                {
                    "session_date": day.isoformat(),
                    "reason": "receipt_verified_taiex_non_session",
                }
            )
            day += timedelta(days=1)
            continue
        limit_path = (args.price_limit_dir / f"{day.isoformat()}.parquet").resolve()
        if not limit_path.is_file() and args.supplemental_price_limit_dir is not None:
            limit_path = (args.supplemental_price_limit_dir / f"{day.isoformat()}.parquet").resolve()
        if not limit_path.is_file():
            raise FileNotFoundError(limit_path)
        session_started = time_module.perf_counter()
        limits = _load_price_limits(limit_path)
        session_receipt: dict[str, Any] = {
            "session_date": day.isoformat(),
            "price_limit_path": str(limit_path),
            "price_limit_sha256": _sha256(limit_path),
            "price_limit_rows": len(limits),
            "modes": [],
            "lifecycle_liquidations": [],
        }
        selected = {
            spec.market: _latest_valid_signal(
                _retained_or_missing_signal_spec(spec, day, source_signal_ids=source_signal_ids,
                                                missing_signal_root=args.missing_signal_root),
                day,
                preferred_signal_id=source_signal_ids.get(
                    (day.isoformat(), spec.market)
                ) or preflight_artifacts[(day.isoformat(), spec.market)]["signal_id"],
                pinned_artifact=source_signal_artifacts.get((day.isoformat(), spec.market)),
            )
            for spec in specs
        }
        official_no_trade_symbols: set[str] = set()
        should_close = day < current.date() or (
            day == current.date()
            and current.timetz().replace(tzinfo=None) >= time(13, 30)
        )
        if should_close:
            (
                canonical_open_by_symbol,
                official_open_source_counts,
                official_no_trade_symbols,
            ) = _official_open_map(
                specs,
                selected,
                day,
                twse_daily_ohlcv_path=twse_daily_ohlcv_path,
                tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
                carried_symbols={spec.market: {str(p["symbol"])
                    for p in engine.state.get("modes", {}).get(spec.market, {}).get("positions", {}).values()
                    if int(p.get("signed_shares") or 0)} for spec in specs},
            )
            canonical_open_source = "official_daily_session_open"
            session_receipt["canonical_open"] = {
                "source": canonical_open_source,
                "valid_open_symbols": len(canonical_open_by_symbol),
                "official_source_counts": official_open_source_counts,
                "official_no_trade_print_count": len(official_no_trade_symbols),
                "official_no_trade_print_symbols": sorted(official_no_trade_symbols),
            }
            official_open_fallback_evidence = {}
            if args.provisional_official_open_fallback:
                requested = {str(row.get("symbol") or "") for value in selected.values()
                             for row in value[4] if abs(float(row.get("target_weight") or 0)) > 0}
                official_open_fallback_evidence, fallback_sources = _verified_official_open_fallbacks(
                    raw_root=args.tw_public_dir.resolve() / "raw", trading_date=day,
                    canonical_opens=canonical_open_by_symbol, symbols=requested)
                session_receipt["canonical_open"]["official_open_fallback_sources"] = fallback_sources
                session_receipt["canonical_open"]["verified_fallback_symbol_count"] = len(official_open_fallback_evidence)
        else:
            if day != current.date() or not (
                bool(args.fetch_current_open)
                or args.current_open_path is not None
                or bool(args.reuse_retained_signal_open)
            ):
                raise RuntimeError(
                    "an unclosed current session requires --fetch-current-open "
                    "or --current-open-path or --reuse-retained-signal-open"
                )
            if args.current_open_path is not None:
                canonical_open_by_symbol, open_provenance = _reuse_current_open_map(
                    source_path=args.current_open_path,
                    state_dir=state_dir,
                    trading_date=day,
                )
                canonical_open_source = str(open_provenance["canonical_source"])
            elif args.reuse_retained_signal_open:
                canonical_open_by_symbol, open_provenance = (
                    _reuse_retained_signal_open_map(
                        specs=specs,
                        selected=selected,
                        state_dir=state_dir,
                        trading_date=day,
                    )
                )
                canonical_open_source = "retained_live_signal_session_open_feature"
            else:
                canonical_open_by_symbol, open_provenance = _capture_current_open_map(
                    specs=specs,
                    selected=selected,
                    state_dir=state_dir,
                    trading_date=day,
                )
                canonical_open_source = "fresh_shioaji_snapshot_session_open"
            session_receipt["canonical_open"] = {
                **open_provenance,
                "canonical_source": canonical_open_source,
            }
        configured_rule_roots = {
            _rule_data_dir(live_configs[spec.market], spec).resolve() for spec in specs
        }
        if len(configured_rule_roots) != 1:
            raise RuntimeError(
                "replay requires one shared exact-session rule source; got "
                f"{sorted(str(path) for path in configured_rule_roots)}"
            )
        configured_rule_root = next(iter(configured_rule_roots))
        replay_rule_root = state_dir / "replay_rule_data" / day.isoformat()
        session_receipt["eligibility_rules"] = _materialize_exact_session_rules(
            source_root=configured_rule_root,
            destination_root=replay_rule_root,
            trading_date=day,
        )
        prepared_modes = []
        for spec in specs:
            generated_at, summary_path, weights_path, summary, rows = selected[
                spec.market
            ]
            symbols = [str(row.get("symbol") or "") for row in rows]
            eligibility, coverage = load_live_eligibility(
                rule_data_dir=replay_rule_root,
                parquet_root=spec.parquet_root,
                symbols=symbols,
                trading_date=day,
            )
            prepared_modes.append(
                (
                    spec,
                    generated_at,
                    summary_path,
                    weights_path,
                    summary,
                    rows,
                    eligibility,
                    coverage,
                )
            )
        requested_book_symbols = (
            []
            if official_open_at_0901
            else _historical_book_request_symbols(
                prepared_modes,
                canonical_open_by_symbol,
            )
        )
        # NAV may exceed the original capital; source discovery must not prune
        # names using the old fixed-capital lot threshold. Carried zero-target
        # names also need the execution source to reduce, not a new entry.
        requested_book_symbols = sorted(set(requested_book_symbols) | {
            str(row["symbol"]) for *_, rows, _eligibility, _coverage in prepared_modes
            for row in rows if abs(float(row.get("target_weight") or 0)) > 0
        } | {
            str(p["symbol"]) for spec in specs
            for p in engine.state.get("modes", {}).get(spec.market, {}).get("positions", {}).values()
            if int(p.get("signed_shares") or 0)
        })
        if official_open_at_0901:
            historical_books = {}
            historical_book_query = {
                "source": "not_required_for_official_open_at_09_01",
                "trading_date": day.isoformat(),
                "requested_symbols": 0,
                "resolved_book_symbols": 0,
                "additional_shioaji_requests": 0,
            }
        elif args.historical_book_root is not None:
            historical_books, historical_book_query = (
                _load_retained_historical_entry_books(
                    historical_book_root=args.historical_book_root.resolve(),
                    trading_date=day,
                    allow_missing=_may_rebuild_missing_retained_book_locally(
                        minute_price_at_0901=minute_price_at_0901,
                        allow_adverse_tick_fallback=args.allow_adverse_tick_fallback,
                        paper_market_at_best=args.paper_market_at_best,
                    ),
                )
            )
            retained_books, retained_query = _retained_missed_opening_0901_rows(
                source_ledger_dir=(
                    args.source_ledger_dir.resolve()
                    if args.source_ledger_dir is not None
                    else None
                ),
                symbols=requested_book_symbols,
                trading_date=day,
            )
            if retained_books:
                # A dated missed-opening receipt is newer evidence than a
                # prior failed replay's immutable book cache. Overlay only
                # that session, preserving every older retained parquet.
                historical_books.update(retained_books)
            historical_book_query["missed_opening_receipt_overlay"] = {
                "source": retained_query.get("source"),
                "resolved_symbols": len(retained_books),
                "source_path": retained_query.get("source_path"),
            }
            historical_book_query[
                "verified_no_trade_through_0901_symbols"
            ] = retained_query.get(
                "verified_no_trade_through_0901_symbols"
            ) or []
            if minute_price_at_0901:
                # Any retained cache can omit carried symbols that were not in
                # that day's model universe. Preserve its exact rows, then
                # resolve the remainder from downloaded minute bars. For the
                # still-open current session only, a bounded historical 09:01
                # query may prove the residual names had no opening print.
                unresolved = sorted(set(requested_book_symbols) - set(historical_books))
                local_books, local_receipt = _local_0901_vwap_rows(
                    minute_roots=minute_data_roots,
                    symbols=unresolved,
                    trading_date=day,
                )
                historical_books.update(local_books)
                historical_book_query["local_missing_overlay"] = {
                    "requested_symbols": len(unresolved),
                    "resolved_symbols": len(local_books),
                    "source": local_receipt.get("source"),
                    "error_counts": local_receipt.get("error_counts") or {},
                }
                unresolved = sorted(
                    set(requested_book_symbols) - set(historical_books)
                )
                if unresolved and day == current.date() and not args.local_only:
                    remote_books, remote_receipt = (
                        fetch_shioaji_historical_stock_0901_vwaps(
                            unresolved,
                            trading_date=day,
                            max_traffic_fraction=float(
                                args.max_shioaji_traffic_fraction
                            ),
                        )
                    )
                    historical_books.update(remote_books)
                    attempted = {
                        str(symbol)
                        for symbol in remote_receipt.get("attempted_symbols") or ()
                    }
                    no_trade = _verified_no_trade_through_0901(
                        requested_symbols=set(unresolved),
                        books=remote_books,
                        query_receipt=remote_receipt,
                    )
                    if no_trade:
                        historical_book_query[
                            "verified_no_trade_through_0901_symbols"
                        ] = sorted(
                            set(
                                historical_book_query.get(
                                    "verified_no_trade_through_0901_symbols"
                                )
                                or ()
                            )
                            | no_trade
                        )
                    historical_book_query["current_missing_remote_overlay"] = {
                        "requested_symbols": len(unresolved),
                        "resolved_symbols": len(remote_books),
                        "attempted_symbols": sorted(attempted),
                        "verified_no_trade_symbols": sorted(no_trade),
                        "error_counts": remote_receipt.get("error_counts") or {},
                        "unqueried_symbols": int(
                            remote_receipt.get("unqueried_symbols") or 0
                        ),
                    }
            historical_book_query.update(
                {
                    "trading_date": day.isoformat(),
                    "requested_symbols": len(requested_book_symbols),
                    "resolved_book_symbols": len(
                        set(requested_book_symbols) & set(historical_books)
                    ),
                }
            )
        elif minute_price_at_0901:
            try:
                local_books, local_query = _local_0901_vwap_rows(
                    minute_roots=minute_data_roots,
                    symbols=requested_book_symbols,
                    trading_date=day,
                )
                retained_books, retained_query = _retained_missed_opening_0901_rows(
                    source_ledger_dir=(
                        args.source_ledger_dir.resolve()
                        if args.source_ledger_dir is not None else None
                    ),
                    symbols=sorted(set(requested_book_symbols) - set(local_books)),
                    trading_date=day,
                )
                local_and_retained_books = {**retained_books, **local_books}
                unresolved = sorted(
                    set(requested_book_symbols) - set(local_and_retained_books)
                )
                remote_books: dict[str, dict[str, Any]] = {}
                remote_query: dict[str, Any] = {
                    "source": "not_required_local_0901_price_complete",
                    "requested_symbols": 0,
                    "queried_symbols": 0,
                    "resolved_symbols": 0,
                    "unqueried_symbols": 0,
                    "error_counts": {},
                    "stopped_for_traffic": False,
                    "attempted_symbols": [],
                }
                if unresolved and args.local_only:
                    remote_query.update(source="local_only_unresolved", requested_symbols=len(unresolved), unqueried_symbols=len(unresolved))
                if unresolved and not args.local_only:
                    try:
                        remote_books, remote_query = (
                            fetch_shioaji_historical_stock_0901_vwaps(
                                unresolved,
                                trading_date=day,
                                max_traffic_fraction=float(
                                    args.max_shioaji_traffic_fraction
                                ),
                            )
                        )
                    except Exception as exc:
                        remote_books = {}
                        remote_query = {
                            "source": "shioaji:historical_0901_minute_price_ticks_then_kbar",
                            "requested_symbols": len(unresolved),
                            "resolved_symbols": 0,
                            "unqueried_symbols": len(unresolved),
                            "query_failed": True,
                            "error_counts": {type(exc).__name__: 1},
                            "error": str(exc),
                            "stopped_for_traffic": False,
                        }
                historical_books = {**local_and_retained_books, **remote_books}
                retained_no_trade = set(
                    retained_query.get(
                        "verified_no_trade_through_0901_symbols"
                    )
                    or ()
                )
                remote_no_trade = _verified_no_trade_through_0901(
                    requested_symbols=set(unresolved),
                    books=remote_books,
                    query_receipt=remote_query,
                )
                verified_no_trade_through_0901 = sorted(
                    retained_no_trade | remote_no_trade
                )
                historical_book_query = {
                    "source": "local_then_retained_then_shioaji_0901_minute_price",
                    "trading_date": day.isoformat(),
                    "requested_symbols": len(requested_book_symbols),
                    "resolved_symbols": len(historical_books),
                    "local": local_query,
                    "retained": retained_query,
                    "remote": remote_query,
                    "unqueried_symbols": int(
                        remote_query.get("unqueried_symbols") or 0
                    ),
                    "error_counts": dict(remote_query.get("error_counts") or {}),
                    "query_failed": bool(remote_query.get("query_failed")),
                    "stopped_for_traffic": bool(
                        remote_query.get("stopped_for_traffic")
                    ),
                    "verified_no_trade_through_0901_symbols": (
                        verified_no_trade_through_0901
                    ),
                }
            except Exception as exc:
                raise RuntimeError(
                    f"{day}: local/retained 09:01 source resolution failed; "
                    "refusing to discard already resolved local prices"
                ) from exc
        else:
            try:
                historical_books, historical_book_query = (
                    fetch_shioaji_historical_stock_entry_books(
                        requested_book_symbols,
                        trading_date=day,
                        max_traffic_fraction=float(args.max_shioaji_traffic_fraction),
                    )
                )
            except Exception as exc:
                historical_books = {}
                historical_book_query = {
                    "source": "shioaji:historical_stock_tick_best_quote",
                    "trading_date": day.isoformat(),
                    "requested_symbols": len(requested_book_symbols),
                    "resolved_book_symbols": 0,
                    "query_failed": True,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                }
        session_receipt["historical_entry_books"] = {
            **historical_book_query,
            **_persist_historical_entry_books(
                state_dir=state_dir,
                trading_date=day,
                books=historical_books,
            ),
        }
        historical_open_overlay = {
            symbol: float(opening)
            for symbol, book in historical_books.items()
            if symbol not in canonical_open_by_symbol
            and (opening := _finite(book.get("session_open_price_0900")))
            is not None
        }
        historical_open_sources = {
            symbol: str(
                historical_books[symbol].get("session_open_price_source")
                or "shioaji:historical_first_trade_session_open"
            )
            for symbol in historical_open_overlay
        }
        missing_first_minute_opens = set(requested_book_symbols) - set(
            canonical_open_by_symbol
        ) - set(historical_open_overlay)
        minute_open_overlay, minute_open_receipt = _local_first_minute_session_opens(
            minute_data_roots,
            trading_date=day,
            symbols=missing_first_minute_opens,
        )
        historical_open_overlay.update(minute_open_overlay)
        historical_open_sources.update(
            {
                symbol: "retained:right_labelled_09_01_positive_volume_bar_open"
                for symbol in minute_open_overlay
            }
        )
        session_receipt["canonical_open"]["first_minute_open_query"] = (
            minute_open_receipt
        )
        if historical_open_overlay:
            overlay_path = (
                state_dir
                / "replay_open_overlays"
                / f"{day.isoformat()}.parquet"
            )
            overlay_path.parent.mkdir(parents=True, exist_ok=True)
            pl.DataFrame(
                [
                    {
                        "trading_date": day,
                        "symbol": symbol,
                        "open_price": opening,
                        "source": historical_open_sources[symbol],
                    }
                    for symbol, opening in sorted(historical_open_overlay.items())
                ]
            ).write_parquet(overlay_path)
            canonical_open_by_symbol.update(historical_open_overlay)
            canonical_open_source += "+historical_first_trade_open_overlay"
            session_receipt["canonical_open"].update(
                {
                    "historical_first_trade_open_overlay_path": str(
                        overlay_path.resolve()
                    ),
                    "historical_first_trade_open_overlay_sha256": _sha256(
                        overlay_path
                    ),
                    "historical_first_trade_open_overlay_symbols": sorted(
                        historical_open_overlay
                    ),
                    "historical_first_trade_open_overlay_count": len(
                        historical_open_overlay
                    ),
                    "valid_open_symbols_after_overlay": len(
                        canonical_open_by_symbol
                    ),
                }
            )
        if args.historical_full_fill_0901 and should_close:
            # V2 is a distinct candidate contract: a full-day Open can be the
            # first print *after* 09:01. Only source-verified first-minute
            # trades may be used as today's opening reference; verified
            # no-print names use the latest earlier real close for model/NAV
            # reference only, never as an invented 09:01 execution price.
            local_first, local_no_trade = _verified_local_0901_observations(
                books=historical_books, trading_date=day,
            )
            daily_rows = _official_aggregate_daily_rows(
                twse_daily_ohlcv_path, tpex_daily_ohlcv_path, day,
            )
            official_zero_no_ohlc = {
                symbol for symbol in requested_book_symbols
                if symbol in daily_rows and _official_zero_volume_no_ohlc(daily_rows[symbol])
            }
            verified_no_trade = local_no_trade | set(
                historical_book_query.get("verified_no_trade_through_0901_symbols") or ()
            ) | official_zero_no_ohlc
            prior_source_hashes = {str(path): _sha256(path) for path in
                                   (twse_daily_ohlcv_path, tpex_daily_ohlcv_path)}
            previous_trades = _previous_official_last_trades(
                symbols=verified_no_trade, trading_date=day,
                twse_path=twse_daily_ohlcv_path, tpex_path=tpex_daily_ohlcv_path,
            )
            if any(_sha256(Path(path)) != digest for path, digest in prior_source_hashes.items()):
                raise RuntimeError(f"{day}: official prior-trade source changed during replay")
            canonical_open_by_symbol, reference_receipt = _causal_0901_reference_map(
                symbols=set(requested_book_symbols), official_daily_opens=canonical_open_by_symbol,
                first_minute_opens=local_first, no_trade=verified_no_trade,
                prior_trades=previous_trades,
            )
            canonical_open_source = "verified_first_minute_trade_or_previous_real_trade_reference"
            reference_receipt["prior_trade_source_sha256"] = prior_source_hashes
            reference_receipt["verified_no_trade_symbols"] = sorted(verified_no_trade)
            reference_receipt["verified_local_first_minute_symbols"] = sorted(local_first)
            reference_receipt["official_full_session_zero_volume_symbols"] = sorted(official_zero_no_ohlc)
            session_receipt["canonical_open"]["causal_0901_reference"] = reference_receipt
            historical_book_query["verified_no_trade_through_0901_symbols"] = sorted(verified_no_trade)
            session_receipt["historical_entry_books"][
                "verified_no_trade_through_0901_symbols"
            ] = sorted(verified_no_trade)
            # The persisted raw books remain unchanged as forensic evidence.
            # V2 execution may consume only receipt-verified first-minute
            # positive-volume records (or an independently retained paper fill,
            # attached later). A source without that proof is not a fill price.
            masked_symbols = sorted(set(historical_books) - set(local_first))
            historical_books = {
                symbol: (book if symbol in local_first else {
                    **book, "execution_price_0901": None, "tick_volume_units_0901": None,
                })
                for symbol, book in historical_books.items()
            }
            session_receipt["historical_entry_books"]["v2_masked_unverified_execution_symbols"] = masked_symbols
        if minute_price_at_0901:
            resolved_symbols = set(historical_books)
            missing_symbols = sorted(
                set(requested_book_symbols) - resolved_symbols
            )
            # The independent per-symbol execution contract must not turn one
            # illiquid/no-print stock into a portfolio-wide outage.  A row
            # without a source-backed 09:01 minute price remains blocked by
            # _prepare_entry_plan; lack of ticks alone is not a blocker because
            # a canonical KBar can supply VWAP or Close. An entirely missing
            # bar is never replaced by the official open, carried last price,
            # a best quote, or an adverse tick. Retain that gap in the receipt.
            historical_book_query.update(
                {
                    "missing_actionable_symbols": missing_symbols,
                    "missing_actionable_symbol_count": len(missing_symbols),
                    "missing_symbol_policy": (
                        "per_symbol_fail_closed_no_price_substitution"
                    ),
                    "portfolio_wide_abort": False,
                }
            )
            session_receipt["historical_entry_books"].update(
                {
                    "missing_actionable_symbols": missing_symbols,
                    "missing_actionable_symbol_count": len(missing_symbols),
                    "missing_symbol_policy": (
                        "per_symbol_fail_closed_no_price_substitution"
                    ),
                    "portfolio_wide_abort": False,
                }
            )
        for (
            spec,
            generated_at,
            summary_path,
            weights_path,
            summary,
            rows,
            eligibility,
            coverage,
        ) in prepared_modes:
            observed = datetime.combine(day, time(9, 1), tzinfo=TAIPEI)
            _validate_replay_policy_summary(spec, day, summary)
            execution_rows, lifecycle_overrides = _apply_lifecycle_zero_targets(
                rows,
                lifecycle_liquidations_by_session.get(day, {}),
            )
            for override in lifecycle_overrides:
                session_receipt["lifecycle_liquidations"].append(
                    {"market": spec.market, **override}
                )
            replay_summary = dict(summary)
            if args.provisional_disabled_research_replay:
                replay_summary.update({
                    "source_day_trade_signal_update_policy": summary.get("day_trade_signal_update_policy"),
                    "source_opening_signal_revision": summary.get("opening_signal_revision"),
                    "day_trade_signal_update_policy": "opening_once_v1",
                    "opening_signal_revision": None,
                    "provisional_minute_source_coverage": True,
                    "historical_bracket_cross_assumption": (
                        HISTORICAL_BRACKET_FULL_CROSS_CONTRACT
                        if args.provisional_bracket_full_on_cross else None),
                })
            replay_summary.update(
                {
                    # register_signal validates its event-time session through
                    # signal_started_at before generated_at. The immutable
                    # source times stay in the source_* fields below; only this
                    # isolated simulation event envelope is stamped at the
                    # replayed open.
                    "generated_at": observed.isoformat(timespec="seconds"),
                    "signal_started_at": observed.isoformat(timespec="seconds"),
                    "summary_path": str(summary_path.resolve()),
                    "weights_path": str(weights_path.resolve()),
                    "simulation_replay": True,
                    "historical_minute_valuation": bool(args.replay_intraday_kbars),
                    "replay_basis": (
                        "observed_0901_else_official_daily_open_assumed_0901_to_intraday_kbar_schedule"
                        if args.provisional_official_open_fallback else
                        "retained_prior_paper_fill_else_source_backed_09_01_full_target_to_intraday_kbar_schedule"
                        if args.historical_full_fill_0901 and should_close and args.replay_intraday_kbars
                        else "retained_prior_paper_fill_else_source_backed_09_01_full_target_to_official_close"
                        if args.historical_full_fill_0901 and should_close
                        else "retained_prior_paper_fill_else_source_backed_09_01_full_target_to_live_quotes"
                        if args.historical_full_fill_0901
                        else
                        "official_09_00_open_inference_to_observed_09_01_minute_price_to_intraday_kbar_schedule"
                        if minute_price_at_0901 and should_close and args.replay_intraday_kbars
                        else "official_09_00_open_inference_to_observed_09_01_minute_price_to_official_close"
                        if minute_price_at_0901 and should_close
                        else "official_09_00_open_inference_to_observed_09_01_minute_price_to_live_quotes"
                        if minute_price_at_0901
                        else "official_session_open_at_09_01_to_official_close"
                        if official_open_at_0901 and should_close
                        else "official_session_open_at_09_01_to_live_quotes"
                        if official_open_at_0901
                        else "historical_best_quote_else_adverse_open_tick_to_official_close"
                        if should_close
                        else "historical_best_quote_else_adverse_open_tick_to_live_quotes"
                    ),
                    "replay_source": (
                        "pinned_official_daily_open_assumption_and_retained_0901_minutes_when_available"
                        if args.provisional_official_open_fallback else
                        "pinned_signal_retained_local_paper_fill_else_source_backed_09_01_minute_price"
                        if args.historical_full_fill_0901
                        else
                        "immutable_live_signal_official_daily_session_open_and_source_backed_09_01_minute_price"
                        if minute_price_at_0901
                        else "immutable_live_signal_and_official_daily_session_open"
                        if official_open_at_0901
                        else "immutable_live_signal_shioaji_historical_tick_and_official_market_data"
                    ),
                    "entry_fill_contract": replay_entry_contract,
                    "entry_liquidity_assumption": (
                        "observed_minute_volume_cap_else_full_quantity_official_open_assumption_no_exchange_fill_claim"
                        if args.provisional_official_open_fallback else
                        "historical_prior_paper_fill_else_09_01_full_target_no_liquidity_or_broker_fill_claim"
                        if args.historical_full_fill_0901
                        else
                        "observed_09_01_minute_price_50pct_volume_capped_no_exchange_fill_claim"
                        if minute_price_at_0901
                        else "official_open_full_requested_paper_quantity_no_exchange_fill_claim"
                        if official_open_at_0901
                        else "historical_best_quote_full_requested_paper_quantity_else_"
                        "adverse_open_tick_no_exchange_depth_claim"
                        if paper_market_at_best
                        else "historical_tick_level_one_depth_else_counterfactual_"
                        "unbounded_adverse_open_tick_fallback"
                    ),
                    "replay_effective_signal_at": observed.isoformat(
                        timespec="seconds"
                    ),
                    "source_signal_generated_at": generated_at.isoformat(
                        timespec="seconds"
                    ),
                    "source_signal_started_at": summary.get("signal_started_at"),
                    "source_signal_ready_at": summary.get("signal_ready_at"),
                }
            )
            quote_rows = list(execution_rows)
            signal_symbols = {
                str(row.get("symbol") or "") for row in execution_rows
            }
            for position in engine.state["modes"].get(spec.market, {}).get("positions", {}).values():
                symbol = str(position.get("symbol") or "")
                if int(position.get("signed_shares") or 0) and symbol not in signal_symbols:
                    # Removal from the model universe requests a reduction,
                    # not disappearance of owned inventory or its quote.
                    quote_rows.append({"symbol": symbol, "target_weight": 0.0,
                                       "open_price": canonical_open_by_symbol.get(symbol)})
                    signal_symbols.add(symbol)
            entry_quotes, entry_price_quality = _entry_quotes(
                quote_rows,
                limits,
                quote_at=observed,
                spec=spec,
                canonical_open_by_symbol=canonical_open_by_symbol,
                canonical_open_source=canonical_open_source,
                historical_books=historical_books,
                official_no_trade_symbols=official_no_trade_symbols,
                observed_no_trade_through_0901_symbols=set(
                    historical_book_query.get(
                        "verified_no_trade_through_0901_symbols"
                    )
                    or ()
                ),
                official_open_fallback_evidence=(official_open_fallback_evidence
                                                if args.provisional_official_open_fallback else None),
            )
            if args.historical_full_fill_0901:
                for symbol, quote in entry_quotes.items():
                    prior_fill = prior_paper_fills.get(
                        (day.isoformat(), spec.market, symbol)
                    )
                    if prior_fill is not None:
                        quote["historical_prior_paper_fill"] = prior_fill
            replay_rows = _canonicalize_signal_rows_for_replay(
                execution_rows,
                canonical_open_by_symbol,
            )
            result = engine.register_signal(
                spec=spec,
                summary=replay_summary,
                signal_rows=replay_rows,
                quotes=entry_quotes,
                eligibility=eligibility,
                eligibility_coverage=coverage,
                now=observed,
                counterfactual_open_replay=True,
            )
            mode = engine.state["modes"][spec.market]
            if args.provisional_disabled_research_replay:
                _require_provisional_research_nav(mode, observed)
            session_receipt["modes"].append(
                {
                    "market": spec.market,
                    "signal_id": summary.get("signal_id"),
                    "signal_generated_at": generated_at.isoformat(timespec="seconds"),
                    "replay_effective_signal_at": observed.isoformat(
                        timespec="seconds"
                    ),
                    "summary_path": str(summary_path.resolve()),
                    "summary_sha256": _sha256(summary_path),
                    "weights_path": str(weights_path.resolve()),
                    "weights_sha256": _sha256(weights_path),
                    "target_rows": len(rows),
                    "actionable_target_rows": sum(
                        abs(float(row.get("target_weight") or 0.0)) > 0.0
                        for row in rows
                    ),
                    "eligibility_coverage": coverage,
                    "register_result": result,
                    "entry_price_quality": entry_price_quality,
                    "entry": _position_stats(mode),
                }
            )
            if result not in {"registered", "already_processed"}:
                receipt["failure"] = {"session_date": day.isoformat(), "market": spec.market,
                                      "register_result": result,
                                      "margin_corporate_action_receipt": mode.get("margin_corporate_action_receipt")}
                session_receipt["close"] = {"status": "blocked_entry_not_promotable"}
                receipt["sessions"].append(session_receipt)
                _atomic_json(state_dir / "rebuild_receipt.json", receipt)
                raise RuntimeError(f"replay entry failed closed: {day} {spec.market}: {result}")

        if should_close and args.replay_intraday_kbars:
            held_symbols = {
                str(position.get("symbol") or "")
                for market in specs_by_market
                for position in (
                    engine.state.get("modes", {}).get(market, {}).get("positions", {})
                    or {}
                ).values()
                if int(position.get("signed_shares") or 0) != 0
            }
            position_symbols = set(held_symbols)
            position_symbols.update(
                str(symbol)
                for market in specs_by_market
                for key in ("pending_reduction_orders", "pending_entry_orders")
                for symbol, order in (
                    engine.state.get("modes", {}).get(market, {}).get(key, {}).items()
                )
                if order.get("status") == "working"
                and int(order.get("remaining_shares") or 0) > 0
            )
            minute_bars, minute_coverage = _minute_bar_rows(
                minute_data_roots,
                trading_date=day,
                symbols={symbol for symbol in position_symbols if symbol},
            )
            no_trade_carries = {
                symbol for symbol in minute_coverage["missing_symbols"]
                if symbol in held_symbols and symbol in official_no_trade_symbols and all(
                    str(p.get("entry_at") or "")[:10] < day.isoformat()
                    and p.get("margin_carry_contract") == MARGIN_CARRY_CONTRACT
                    for market in specs_by_market
                    for p in engine.state["modes"][market].get("positions", {}).values()
                    if p.get("symbol") == symbol and int(p.get("signed_shares") or 0)
                )
            }
            missing_paths = _classify_missing_intraday_paths(set(minute_coverage["missing_symbols"]),
                held_symbols=held_symbols, official_no_trade_carries=no_trade_carries)
            minute_coverage.update(missing_paths)
            minute_coverage["official_no_trade_carried_symbols"] = sorted(no_trade_carries)
            if missing_paths["missing_held_symbols"] and not args.provisional_disabled_research_replay:
                session_receipt["intraday_replay"] = minute_coverage
                session_receipt["close"] = {"status": "blocked_missing_held_minute_path"}
                receipt["failure"] = {"session_date": day.isoformat(),
                                      "missing_held_symbols": missing_paths["missing_held_symbols"]}
                receipt["sessions"].append(session_receipt)
                _atomic_json(state_dir / "rebuild_receipt.json", receipt)
                raise RuntimeError(
                    f"missing retained minute path for {day}: "
                    f"{missing_paths['missing_held_symbols'][:30]}"
                )
            session_receipt["intraday_replay"] = {
                **minute_coverage,
                **({"provisional_minute_source_coverage": True,
                    "missing_minutes_are_not_zero_trade_evidence": True}
                   if args.provisional_disabled_research_replay else {}),
                **({"historical_bracket_cross_assumption": HISTORICAL_BRACKET_FULL_CROSS_CONTRACT,
                    "full_bracket_fill_is_assumed_not_broker_or_exchange_fill": True,
                    "stop_fill_price": "adverse_observed_minute_extreme"}
                   if args.provisional_bracket_full_on_cross else {}),
                "contract": (
                    HISTORICAL_FULL_KBAR_FILL_CONTRACT
                    if args.historical_full_fill_0901 else HISTORICAL_KBAR_FILL_CONTRACT
                ),
                "same_minute_bracket_order": "stop_before_take_profit",
                "minute_volume_participation": (
                    None if args.historical_full_fill_0901
                    else MINUTE_VOLUME_PARTICIPATION
                ),
                "historical_best_bid_ask_claimed": False,
            }
            engine.begin_deferred_ledger_writes()
            terminal_close_quality = {}

            def terminal_close_quotes():
                quotes, quality = _close_quotes(engine, specs_by_market,
                    trading_date=day,
                    quote_at=datetime.combine(day, time(13, 30), tzinfo=TAIPEI),
                    twse_daily_ohlcv_path=twse_daily_ohlcv_path,
                    tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
                    official_raw_root=args.tw_public_dir.resolve() / "raw")
                terminal_close_quality.update(quality)
                if args.provisional_disabled_research_replay:
                    # An official close does not prove a 13:30 observed trade.
                    # Unknown minutes remain unresolved, never synthetic fills.
                    accepted = _observed_terminal_quotes_only(quotes, minute_bars, trading_date=day)
                    if args.provisional_nontrade_accounting:
                        settlement = _settle_provisional_unobserved_terminal(engine,
                            markets=list(specs_by_market), trading_date=day, official_quotes=quotes,
                            accepted_quotes=accepted, bars=minute_bars, coverage=minute_coverage,
                            limit_path=limit_path, limit_sha=session_receipt["price_limit_sha256"],
                            allow_official_close_reference=bool(args.provisional_official_close_reference))
                        terminal_close_quality["nontrade_settlement"] = settlement
                    quotes = accepted
                return quotes

            _replay_historical_intraday(
                engine,
                markets=list(specs_by_market),
                bars=minute_bars,
                trading_date=day,
                terminal_close_quote_provider=(terminal_close_quotes
                    if any(s.terminal_liquidation_unlimited_capacity for s in specs) else None),
                research_source_context={"price_limit_path": str(limit_path),
                    "price_limit_sha256": session_receipt["price_limit_sha256"],
                    "intraday_replay": minute_coverage},
            )
        elif not should_close and args.replay_intraday_kbars:
            current_symbols = {
                str(position.get("symbol") or "")
                for market in specs_by_market
                for position in (
                    engine.state.get("modes", {})
                    .get(market, {})
                    .get("positions", {})
                    .values()
                )
                if int(position.get("signed_shares") or 0) != 0
            }
            current_symbols.update(
                str(symbol)
                for market in specs_by_market
                for key in ("pending_reduction_orders", "pending_entry_orders")
                for symbol, order in (
                    engine.state.get("modes", {}).get(market, {}).get(key, {}).items()
                )
                if order.get("status") == "working"
                and int(order.get("remaining_shares") or 0) > 0
            )
            minute_bars, minute_coverage = _minute_bar_rows(
                minute_data_roots,
                trading_date=day,
                symbols={symbol for symbol in current_symbols if symbol},
            )
            available_minutes = [
                datetime.fromisoformat(minute)
                for rows_by_minute in minute_bars.values()
                for minute in rows_by_minute
            ]
            safe_completed_cutoff = datetime.now(TAIPEI).replace(
                second=0, microsecond=0
            ) - timedelta(minutes=1)
            available_minutes = [
                minute
                for minute in available_minutes
                if minute <= safe_completed_cutoff
            ]
            if not available_minutes:
                raise RuntimeError(
                    f"no completed retained intraday minute source for {day}"
                )
            current_cutoff = min(max(available_minutes), safe_completed_cutoff)
            session_receipt["intraday_replay"] = {
                **minute_coverage,
                "contract": HISTORICAL_KBAR_FILL_CONTRACT,
                "same_minute_bracket_order": "stop_before_new_entry_sweep",
                "minute_volume_participation": MINUTE_VOLUME_PARTICIPATION,
                "historical_best_bid_ask_claimed": False,
                "current_open_completed_through": current_cutoff.isoformat(
                    timespec="minutes"
                ),
            }
            engine.begin_deferred_ledger_writes()
            _replay_historical_intraday(
                engine,
                markets=list(specs_by_market),
                bars=minute_bars,
                trading_date=day,
                end_at=current_cutoff.time(),
            )
            engine.flush_deferred_ledger_writes()
            engine._persist(current_cutoff)  # noqa: SLF001 - current replay transaction

        if should_close:
            close_at = datetime.combine(day, time(13, 30), tzinfo=TAIPEI)
            close_quotes, close_quality = _close_quotes(
                engine,
                specs_by_market,
                trading_date=day,
                quote_at=close_at,
                twse_daily_ohlcv_path=twse_daily_ohlcv_path,
                tpex_daily_ohlcv_path=tpex_daily_ohlcv_path,
                official_raw_root=args.tw_public_dir.resolve() / "raw",
            )
            if args.replay_intraday_kbars and terminal_close_quality:
                close_quality = terminal_close_quality
            if not args.replay_intraday_kbars:
                engine.process_quotes(quotes=close_quotes, now=close_at)
            if args.replay_intraday_kbars:
                # Commit all append-only ledgers before advancing state.json.
                # The live process still fsyncs each call; only this isolated
                # completed-session replay batches writes at the day boundary.
                for mode in engine.state["modes"].values():
                    if (mode.get("historical_bracket_full_cross_count") or mode.get("nontrade_settlement_count")
                            or mode.get("historical_open_fallback_fill_count")):
                        # A later ordinary terminal routine may report flat;
                        # it cannot turn a full-cross assumption into evidence
                        # of an actual market or broker execution.
                        mode["execution_evidence_complete"] = False
                engine.flush_deferred_ledger_writes()
                engine._persist(close_at)  # noqa: SLF001 - session transaction
            session_receipt["close"] = {
                "status": (
                    "assumed_margin_inventory_carried"
                    if any(int(engine.state["modes"][m].get("open_position_count") or 0) for m in specs_by_market)
                    and all(engine.state["modes"][m].get("margin_carry_contract") == MARGIN_CARRY_CONTRACT for m in specs_by_market)
                    else
                    "unresolved_delivery_obligation_at_close"
                    if any(int(engine.state["modes"][m].get("open_position_count") or 0) for m in specs_by_market)
                    else "session_flat_with_nontrade_book_assumptions"
                    if (terminal_close_quality.get("nontrade_settlement") or {}).get("position_count")
                    else "session_flat_no_broker_fill_claim"
                    if args.provisional_disabled_research_replay
                    else "settled_official_close"
                ),
                **close_quality,
            }
            for mode_receipt in session_receipt["modes"]:
                mode_receipt["after_close"] = _position_stats(
                    engine.state["modes"][mode_receipt["market"]]
                )
        else:
            session_receipt["close"] = {
                "status": "current_session_left_open_for_live_service"
            }
            for mode_receipt in session_receipt["modes"]:
                mode_receipt["current_open"] = _position_stats(
                    engine.state["modes"][mode_receipt["market"]]
                )
        receipt["sessions"].append(session_receipt)
        # A failed later day must retain its completed-prefix audit. Never
        # restart a failed replay by pretending an unresolved carry is flat.
        _atomic_json(state_dir / "rebuild_receipt.json", receipt)
        print(json.dumps({"event": "replay_session_complete", "session_date": day.isoformat(),
            "completed_sessions": len(receipt["sessions"]), "expected_sessions": len(official_sessions),
            "modes": len(specs), "close_status": session_receipt["close"]["status"],
            "rebuild_wall_ms": round((time_module.perf_counter() - session_started) * 1000, 3),
            "not_live_execution_latency": True}), flush=True)
        day += timedelta(days=1)

    _atomic_json(state_dir / "rebuild_receipt.json", receipt)
    if args.historical_full_fill_0901:
        # Promotion exchanges whole directories. Preserve selected original
        # paper records inside the isolated candidate before that can happen.
        from scripts.stage_tw_day_trade_prior_paper_source import stage
        stage(state_dir)
    print(
        json.dumps(
            {
                "state_dir": str(state_dir),
                "sessions": [
                    {
                        "session_date": session["session_date"],
                        "close_status": session["close"]["status"],
                        "modes": {
                            mode["market"]: mode["entry"] for mode in session["modes"]
                        },
                    }
                    for session in receipt["sessions"]
                ],
            },
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
