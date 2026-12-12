"""Join canonical reference publications and an optional native opening audit.

Read only formal receipts. This is not a replay, provider client, or panel poll.
Run after a phase and again after background attribution to distinguish missing
publication, missing capture, exact-score proof and availability of methods.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime
from pathlib import Path
import time
from zoneinfo import ZoneInfo

from scripts.audit_tw_score_attribution_opening import CONTRACT as OPENING_CONTRACT, stamp
from stockagent.live.completed_inference_cache import identity_digest
from stockagent.live.market_config import load_market_configs, resolved_live_output_dir
from stockagent.live.public_dashboards import public_paper_signal_key
from stockagent.live.score_attribution_store import (
    CAPTURE_CONTRACT, CONTRACT, INPUT_LIMIT, attribution_root, read_object, report_name, revision_directory, write_private_json,
)
from stockagent.live.tw_day_trade_daily_references import REFERENCE_HEADS, read_committed_reference
from stockagent.live.tw_day_trade_futures_preview import opening_coverage_summary


TAIPEI = ZoneInfo("Asia/Taipei")


def _rank_counts(directory, expected, targets):
    """Count bound per-stock status receipts, not a revision's summary flag."""
    from stockagent.live.score_attribution_store import _public_body
    from stockagent.live.score_ig_precision import public_evidence
    tally = Counter()
    for symbol, target in targets.items():
        report = directory / report_name(symbol)
        try:
            status = read_object(report.with_suffix(".status.json"), 8192)
            if (not report.is_file() or status.get("symbol") != symbol or status.get("score") != target[1]
                    or status.get("contract") != CONTRACT or any(status.get(k) != v for k, v in expected.items())):
                raise ValueError("rank identity mismatch")
            _public_body(status, detail=False)
            method = status["methods"]["integrated_gradients"]
            grid = public_evidence(status.get("rank_precision"), method)
            if method["status"] == "verified":
                tally["grid_verified" if grid else "legacy_additive"] += 1
            elif method["status"] == "pending" and grid and grid.get("node_cap_reached"):
                tally["grid_node_cap"] += 1
            else:
                tally[method["status"]] += 1
        except FileNotFoundError:
            tally["group_only"] += 1
        except (OSError, KeyError, IndexError, TypeError, ValueError, OverflowError):
            tally["invalid_rank_receipt"] += 1
    return dict(tally)


def _original_proof(vault, market, identity_day, session, key, signal_id, phase, published):
    from stockagent.live.score_verification import read_score_proof
    from stockagent.live.tw_signal_versions import close_head, is_current_close, rolling_input_root

    scope=vault
    if phase=="close" and close_head(vault,market).exists():
        if not is_current_close(vault,market,identity_day,key):
            return {"capture":"superseded_close", "score":"unverified"}
        scope=rolling_input_root(vault,market,identity_day,key)
    directory = revision_directory(scope, market, identity_day, key)
    try:
        header = read_object(directory / "capture.json", 8192)
    except FileNotFoundError:
        return {"capture": "missing_original", "score": "unverified"}
    identity = {"market": market, "day": identity_day, "key": key, "phase": phase, "session_date": session}
    if header.get("contract") != CAPTURE_CONTRACT or any(header.get(k) != v for k, v in identity.items()):
        return {"capture": "receipt_mismatch", "score": "unverified"}
    if header.get("status") != "captured":
        return {"capture": header.get("status") or "unverified", "score": "unverified",
                "capture_failure": header.get("failure_reason")}
    job = read_object(directory / "input.json", INPUT_LIMIT)
    binding = identity_digest({k: v for k, v in job.items() if k != "receipt_id"})
    if (job.get("contract") != CAPTURE_CONTRACT or any(job.get(k) != v for k, v in identity.items())
            or job.get("signal_id") != signal_id or stamp(job.get("published_at")) != published
            or job.get("score_field") != header.get("score_field") or job.get("status") != "captured"
            or job.get("receipt_id") != binding or binding != header.get("receipt_id")):
        return {"capture": "receipt_mismatch", "score": "unverified"}
    proof = read_score_proof(vault, job)
    if proof is None:
        return {"capture": "captured", "score": "awaiting_background"}
    if proof["status"] != "verified":
        return {"capture": "captured", "score": proof["status"], "eligible_count": proof["eligible_count"]}
    expected = {"market": market, "day": identity_day, "key": key, "input_receipt": binding}
    for filename, limit in (("group_index.json", 192 * 1024), ("progress.json", 8192)):
        try:
            result = read_object(directory / filename, limit)
        except FileNotFoundError:
            continue
        if any(result.get(k) != v for k, v in expected.items()):
            continue
        if (filename == "group_index.json" and result.get("contract") == CONTRACT
                and isinstance(result.get("targets"), dict) and (directory / "group_projection.json").is_file()):
            return {"capture": "captured", "score": "exact_group_available", "group_targets": len(result["targets"]),
                    "per_stock_rank_states": _rank_counts(directory, expected, result["targets"])}
        if (result.get("status")=="waiting_baseline" and result.get("original_score_verified") is True
                and result.get("maximum_score_error") == 0):
            return {"capture": "captured", "score": "exact_waiting_historical_baseline"}
    return {"capture": "captured", "score": "exact_original_score", "eligible_count": proof["eligible_count"]}


def collect(repo: Path, session: date, *, now: datetime, opening: dict | None = None) -> dict:
    start = time.monotonic()
    if now.utcoffset() is None or session > now.astimezone(TAIPEI).date():
        raise ValueError("session/observation clock is invalid")
    day = session.isoformat()
    configs = load_market_configs(repo / "services/discord_bot/markets")
    try:
        overrides = read_object(repo / "artifacts/discord_bot/state.json", 4 * 1024**2).get("markets", {})
    except FileNotFoundError:
        overrides = {}
    modes = {m: cfg for m, cfg in configs.items() if cfg.day_trade_simulation_enabled
             and overrides.get(m, {}).get("enabled", cfg.enabled)}
    vault = attribution_root(repo)
    phases = {}
    for phase, name in REFERENCE_HEADS.items():
        rows = {}
        for market, config in modes.items():
            root = repo / resolved_live_output_dir(config)
            try:
                generation, _, _, summary = read_committed_reference(root, market=market, phase=phase)
                pointer = read_object(root / name, 64 * 1024)
                published = stamp(pointer["reference_evidence"]["published_at"])
                # Legacy asof_date is stored as a Taipei wall string, without an offset.
                # It supplies the artifact identity day, not the publication clock.
                identity_day = date.fromisoformat(str(summary["asof_date"])[:10]).isoformat()
                if pointer["signal_id"] != summary["signal_id"] or not published or published > now:
                    raise ValueError("publication changed or is in the future")
            except (OSError, KeyError, TypeError, ValueError):
                rows[market] = {"publication": "head_missing_or_unverified"}
                continue
            if generation.session_date != day:
                rows[market] = {"publication": "not_this_session", "head_session": generation.session_date}
                continue
            ready = stamp(generation.source_ready_at)
            key = public_paper_signal_key({"market": market, "session_date": identity_day,
                                          "signal_id": pointer["signal_id"]})
            try:
                proof = _original_proof(vault, market, identity_day, day, key, pointer["signal_id"], phase, published)
            except (OSError, KeyError, TypeError, ValueError):
                proof = {"capture": "receipt_read_failed", "score": "unverified"}
            rows[market] = {"publication": "published", "published_at": published.isoformat(),
                            "source_to_publication_ms": round((published - ready).total_seconds() * 1000, 3),
                            "key": key, "price_session": generation.price_date, **proof}
        phases[phase] = {"modes": rows, **{field: dict(Counter(row[field] for row in rows.values() if field in row))
                                          for field in ("publication", "capture", "score")}}
    native_opening = {"status": "native_journal_report_not_supplied"}
    if opening is not None:
        observed = stamp(opening.get("observed_at"))
        if (opening.get("contract") != OPENING_CONTRACT or opening.get("session_date") != day
                or set(opening.get("modes", {})) != set(modes)
                or observed is None or not (datetime.combine(session, datetime.min.time(), TAIPEI) <= observed <= now)):
            raise ValueError("opening audit cannot be joined to this session/roster")
        native_opening = {"status": "native_report_joined", "observed_at": opening["observed_at"],
                          "quality": opening["quality"], "post_pointer_enqueue_ms": opening["post_pointer_enqueue_ms"],
                          "modes": {m: {k: v for k, v in row.items() if k != "versions"}
                                    for m, row in opening["modes"].items()}}
    return {"contract": "tw_score_attribution_phases_v1", "session": day, "observed_at": now.isoformat(),
            "configured_modes": len(modes), "phase_heads": phases, "opening": native_opening,
            "futures_source": opening_coverage_summary(repo / "artifacts/live/tw_day_trade_simulation", session=session, observed=now),
            "scope": "current formal reference heads; opening revisions only from native fenced audit",
            "audit_wall_ms": round((time.monotonic() - start) * 1000, 3)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--session-date", required=True, type=date.fromisoformat)
    p.add_argument("--opening-report", type=Path)
    p.add_argument("--output", required=True, type=Path)
    args = p.parse_args()
    if args.output.exists():
        p.error("use a new output path to preserve prior evidence")
    opening = read_object(args.opening_report, 64 * 1024**2) if args.opening_report else None
    report = collect(Path.cwd(), args.session_date, now=datetime.now(TAIPEI), opening=opening)
    write_private_json(args.output, report)


if __name__ == "__main__":
    main()
