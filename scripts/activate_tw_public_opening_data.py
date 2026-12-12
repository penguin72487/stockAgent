#!/usr/bin/env python3
"""Atomically activate accepted live TW public data for opening workflows.

The local opening path never reads or materializes a packed snapshot.  Packed
publication remains an independent Syncthing cold-backup contract; this command
only selects the already accepted live source tree after rechecking freshness,
source-monitor health, and exact-session day-trade eligibility.
"""

from __future__ import annotations

import argparse
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import sys
import uuid
from typing import Any, Mapping
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.run_tw_public_0830_check import (  # noqa: E402
    _accepted_source_names,
    _event_monitor_errors,
    _publication_errors,
    _same_session_accepted,
)
from scripts.watch_tw_public_publication_group import (  # noqa: E402
    _latest_completed_taiex_session,
    _preopen_acceptance_errors,
)
from stockagent.live.tw_day_trade_simulation import (  # noqa: E402
    require_exact_session_eligibility,
)
from stockagent.live.tw_opening_source_scope import (
    PRICE_ONLY_MODE, PROJECTED_MODES, checkpoint_dependencies, scoped_event_versions, scoped_publication,
)


TAIPEI = ZoneInfo("Asia/Taipei")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market", choices=(PRICE_ONLY_MODE,), help="Use this checkpoint's separate source receipt; never relink or promote global metadata.")
    parser.add_argument(
        "--live-root", type=Path, default=Path("/srv/stockagent-live/data_tw_public")
    )
    parser.add_argument("--link", type=Path, default=Path("data_tw_public"))
    parser.add_argument(
        "--publication-receipt",
        type=Path,
        default=Path(
            "artifacts/data_refresh/tw_public/publications/preopen_all/latest.json"
        ),
    )
    parser.add_argument(
        "--eligibility-receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_day_trade_eligibility/latest.json"),
    )
    parser.add_argument(
        "--event-receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/events/latest.json"),
    )
    parser.add_argument(
        "--receipt",
        type=Path,
        default=Path("artifacts/data_refresh/tw_public/opening_activation/latest.json"),
    )
    return parser.parse_args()


def _repo_path(path: Path) -> Path:
    return path if path.is_absolute() else REPO_ROOT / path


def _json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    temporary.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def _atomic_symlink(target: Path, link: Path) -> None:
    link.parent.mkdir(parents=True, exist_ok=True)
    if link.exists() and not link.is_symlink():
        raise RuntimeError(f"refusing to replace non-symlink path: {link}")
    temporary = link.with_name(f".{link.name}.tmp.{uuid.uuid4().hex}")
    try:
        os.symlink(str(target), temporary)
        os.replace(temporary, link)
    finally:
        temporary.unlink(missing_ok=True)


def exact_opening_context(repo, live_root, link, observed, expected_latest, *, eligibility_path=None):
    """Proof shared by scoped lanes. A completed session is not today's eligibility."""
    from stockagent.live.tw_day_trade_daily_references import clock, generation_digest

    session = observed.astimezone(TAIPEI).date().isoformat()
    if not link.is_symlink() or not link.samefile(live_root) or expected_latest >= session:
        raise ValueError("scoped admission requires the already active canonical live root and prior close")
    base = repo / "artifacts/data_refresh"
    close = _json(base / "tw_public/completed_session/latest.json")
    after = close.get("after") or {}
    # The close service binds the date of both venues, stock panel, features
    # and action projections. An unapplied result or a later date is not evidence.
    if (close.get("status") != "ok" or close.get("expected_date") != expected_latest
            or close.get("price_anchor") != "official_session_close"
            or close.get("derived_validation_contract") != "completed_session_read_then_write_v2"
            or not live_root.samefile(close["live_root"]) or after.get("current") is not True or after.get("errors") != []
            or any((after.get("dates") or {}).get(key) != expected_latest for key in
                   ("twse_close","tpex_close","stock_panel","public_features","corporate_action_reference","corporate_action_entitlements"))
            or clock(close.get("completed_at_taipei")) > observed):
        raise ValueError("no accepted prior-session close for this decision")
    eligibility = _json(eligibility_path or base / "tw_day_trade_eligibility/latest.json")
    stamp = clock(eligibility.get("completed_at"))
    if (eligibility.get("status") != "ok" or eligibility.get("trading_date") != session
            or not live_root.samefile(eligibility["live_root"])
            or stamp.date().isoformat() != session or stamp > observed):
        raise ValueError("no exact current-session eligibility receipt")
    coverage = require_exact_session_eligibility(rule_data_dir=live_root, parquet_root=live_root/"stocks",
                                                trading_date=observed.astimezone(TAIPEI).date())
    if not _same_session_accepted({"same_session_eligibility": {"trading_date":session,"venues":coverage}}, trading_date=session):
        raise ValueError("both venues must match this exact trading session")
    hashes = {}
    for venue in coverage:
        proof = eligibility.get(venue) or {}
        digest = proof.get("body_sha256")
        if (proof.get("trading_date") != session or not isinstance(digest, str)
                or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest)):
            raise ValueError("official eligibility body is not bound: " + venue)
        hashes[venue] = digest
    publication_clock = clock(close["source_publication_completed_at_taipei"])
    if publication_clock > clock(close["completed_at_taipei"]):
        raise ValueError("close source publication postdates its acceptance")
    return {"decision_session":session, "completed_session":expected_latest, "close_source_ready_at":publication_clock.isoformat(),
            "close_sha256":generation_digest([expected_latest,close["price_anchor"],after["dates"],
                                              close.get("source_publication_completed_at_taipei")]),
            "eligibility":coverage,"eligible_source_sha256":hashes,
            "source_ready_at":max(stamp, clock(close["completed_at_taipei"])).isoformat()}


def price_only_admission(*, repo, live_root, link, cfg, observed, expected_latest, publication_path,
                         event_path, eligibility_path):
    from scripts.finalize_tw_public_completed_session import _derived_state
    from scripts.run_tw_public_0830_check import accepted_preopen_reference
    from stockagent.live.tw_day_trade_daily_references import generation_digest
    from stockagent.live.tw_public_source_guard import live_tw_public_source_read_guard

    checkpoint = repo / cfg.checkpoint_path
    dep = checkpoint_dependencies(cfg.market, checkpoint)
    unused = set(dep["unused_collector_sources"])
    day = observed.astimezone(TAIPEI).date().isoformat()
    roster = set(_accepted_source_names())
    with live_tw_public_source_read_guard(live_root / "stocks"):
        full = accepted_preopen_reference(repo_root=repo, parquet_root=live_root/"stocks", session_date=day,
                                          expected_latest=expected_latest, observed=observed)
        if full is not None and link.is_symlink() and link.samefile(live_root):
            return {**dep, "decision_session":day, "completed_session":expected_latest,
                    "source_generation":full.source_generation, "source_ready_at":full.source_ready_at,
                    "required_source_count":len(roster),"unrelated_failed_collectors":[],"admission":"full_0830"}
        if not unused:
            raise ValueError("unrecognized checkpoint axes; no exemption from the full opening gate")
        publication = _json(publication_path)
        finished = scoped_publication(publication, directory=publication_path.parent, live_root=live_root,
                                      roster=roster, unused=unused, session=day, prior=expected_latest, now=observed)
        versions = scoped_event_versions(_json(event_path), roster=roster, unused=unused, now=observed)
        context = exact_opening_context(repo, live_root, link, observed, expected_latest, eligibility_path=eligibility_path)
        # Keep the canonical same-date revision, calendar, universe and corporate
        # action checks. Only replace the need for an unrelated fresh HTTP probe.
        if _derived_state(live_root, expected_date=expected_latest, session_date=day)["current"] is not True:
            raise ValueError("actual derived inputs or their source receipts are not current")
    return {**dep, **context, "source_ready_at":max(datetime.fromisoformat(context["source_ready_at"]), finished).isoformat(),
            "source_generation":generation_digest([dep, context["close_sha256"], context["eligible_source_sha256"], versions]), "required_source_count":len(versions),
            "unrelated_failed_collectors":[r["dataset"] for r in publication["failed_datasets"]]}


def mode_reference_source(*, repo, cfg, experiment, observed, session, expected):
    """A reference may be model-scoped; it is never the global 08:30 ACK."""
    from stockagent.live.tw_day_trade_daily_references import ReferenceGeneration
    market = getattr(cfg, "market", None)
    if market != PRICE_ONLY_MODE and (market not in PROJECTED_MODES or not getattr(experiment.data, "factorized_feature_manifest", None)):
        return None
    public = Path(experiment.data.parquet_root).resolve(strict=True).parent
    if cfg.market == PRICE_ONLY_MODE:
        base = repo / "artifacts/data_refresh"
        proof = price_only_admission(repo=repo, live_root=public, link=repo/"data_tw_public", cfg=cfg,
                    observed=observed, expected_latest=expected,
                    publication_path=base/"tw_public/publications/preopen_all/latest.json",
                    event_path=base/"tw_public/events/latest.json",
                    eligibility_path=base/"tw_day_trade_eligibility/latest.json")
    elif getattr(experiment.data, "factorized_feature_manifest", None):
        from scripts.update_tw_day_trade_factorized_live import projection_paths, verified_projected_opening_inputs
        common = projection_paths(repo)
        pointer = common["output"] / "current/factorized_manifest.json"
        if not public.samefile(common["public"]) or not pointer.samefile(experiment.data.factorized_feature_manifest):
            raise ValueError("not this checkpoint family's published projection")
        proof = verified_projected_opening_inputs(repo=repo, observed=observed, **common)
    else:
        return None
    if proof["decision_session"] != session or proof["completed_session"] != expected:
        raise ValueError("model-scoped receipt has a different decision or input session")
    return ReferenceGeneration("preopen",session,expected,proof["source_generation"],proof["source_ready_at"])


def main() -> int:
    args = parse_args()
    observed = datetime.now(TAIPEI)
    session_date = observed.date().isoformat()
    live_root = args.live_root.expanduser().resolve(strict=True)
    link = _repo_path(args.link).absolute()
    receipt_path = _repo_path(args.receipt)
    publication_path = _repo_path(args.publication_receipt)
    eligibility_path = _repo_path(args.eligibility_receipt)
    event_path = _repo_path(args.event_receipt)
    expected_latest = _latest_completed_taiex_session(live_root, observed=observed)

    if getattr(args, "market", None):
        from stockagent.live.market_config import load_market_config
        mode = args.market
        cfg = load_market_config(REPO_ROOT / "services/discord_bot/markets" / (mode + ".yaml"))
        path = receipt_path.parent / "modes" / mode / "latest.json"
        result = {"contract":"checkpoint_scoped_opening_sources_v1","market":mode,"session_date":session_date,
                  "started_at_taipei":observed.isoformat(),"global_metadata_promoted":False,"ledger_writes":0}
        try:
            result.update(price_only_admission(repo=REPO_ROOT, live_root=live_root, link=link, cfg=cfg, observed=observed,
                          expected_latest=expected_latest, publication_path=publication_path, event_path=event_path,
                          eligibility_path=eligibility_path), status="ok")
        except (OSError, RuntimeError, KeyError, ValueError, TypeError) as exc:
            result.update(status="waiting_source", reason=f"{type(exc).__name__}: {exc}")
        result["completed_at_taipei"] = datetime.now(TAIPEI).isoformat()
        _atomic_json(path, result)
        _atomic_json(path.parent / "runs" / (observed.strftime("%Y%m%dT%H%M%S%f") + ".json"), result)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0 if result["status"] == "ok" else 1

    publication = _json(publication_path)
    failures = [
        f"publication:{item}"
        for item in _publication_errors(
            publication,
            session_date=session_date,
            expected_latest=expected_latest,
        )
    ]
    live_summary = _json(live_root / "download_summary.json")
    failures.extend(
        f"live_summary:{item}"
        for item in _preopen_acceptance_errors(
            live_summary,
            expected_end_date=expected_latest,
            expected_dataset_count=len(_accepted_source_names()),
        )
    )
    event_receipt = _json(event_path)
    failures.extend(
        f"event_monitor:{item}"
        for item in _event_monitor_errors(event_receipt, observed=observed)
    )

    eligibility_receipt = _json(eligibility_path)
    try:
        coverage = require_exact_session_eligibility(
            rule_data_dir=live_root,
            parquet_root=live_root / "stocks",
            trading_date=observed.date(),
        )
    except (OSError, RuntimeError, ValueError) as exc:
        coverage = {}
        failures.append(f"eligibility:{type(exc).__name__}: {exc}")
    eligibility = {
        "trading_date": session_date,
        "venues": coverage,
        "receipt": str(eligibility_path),
        "receipt_status": eligibility_receipt.get("status"),
        "receipt_trading_date": eligibility_receipt.get("trading_date"),
    }
    if not _same_session_accepted(
        {"same_session_eligibility": eligibility}, trading_date=session_date
    ):
        failures.append("eligibility:both exact-session venues are not covered")
    if (
        eligibility_receipt.get("status") != "ok"
        or eligibility_receipt.get("trading_date") != session_date
    ):
        failures.append("eligibility:publication watcher receipt is not current")

    activated = False
    activation_action: str | None = None
    if not failures:
        lock_path = live_root.parent / ".locks" / "tw-public-refresh.lock"
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with lock_path.open("a+", encoding="utf-8") as lock_handle:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_SH)
            # The live root is the mutable runtime boundary.  A verified packed
            # materialization is an immutable delivery/cache proof and must
            # never receive panel-cache or collector writes through this link.
            _atomic_symlink(live_root, link)
            activation_action = "linked_accepted_mutable_live_root"
            activated = link.resolve(strict=True) == live_root
        if not activated:
            failures.append("active_link:link target did not resolve to accepted live root")

    completed = datetime.now(TAIPEI)
    payload = {
        "schema_version": 1,
        "status": "ok" if not failures and activated else "failed",
        "started_at_taipei": observed.isoformat(),
        "completed_at_taipei": completed.isoformat(),
        "elapsed_seconds": (completed - observed).total_seconds(),
        "session_date": session_date,
        "expected_latest_date": expected_latest,
        "live_end_date": live_summary.get("end_date"),
        "live_root": str(live_root),
        "link": str(link),
        "active_target": str(link.resolve(strict=False)),
        "activated": activated,
        "activation_action": activation_action,
        "failures": failures,
        "source_count": len(_accepted_source_names()),
        "event_monitor_updated_at": event_receipt.get("updated_at_taipei"),
        "same_session_eligibility": eligibility,
        "simulation_only": True,
        "production_order_possible": False,
    }
    _atomic_json(receipt_path, payload)
    run_path = receipt_path.parent / "runs" / (
        observed.strftime("%Y%m%dT%H%M%S%f") + ".json"
    )
    _atomic_json(run_path, payload)
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
    return 0 if payload["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
