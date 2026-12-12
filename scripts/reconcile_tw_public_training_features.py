#!/usr/bin/env python3
"""Rebuild TW training features only when model inputs or close coverage change.

Mutable OpenAPI snapshots use complete source-byte receipts. Original release
archives use a feature-semantic receipt so an unchanged value/clock does not
rebuild 9.5 million rows merely because official HTML markup was rewrapped.
Changed inputs are reused only when exact source-partition or audited
non-feature proofs establish what can be preserved. Unproven changes fall
back to a full-history rebuild, rather than a blind fixed-window rewrite.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, time
import fcntl
import json
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.data.tw_public_features import (  # noqa: E402
    DEFAULT_MARKET_SYMBOL,
    _incremental_base_is_compatible,
    _requested_feature_cutoff,
    _source_content_receipts,
    _symbol_universe_receipt,
)
from stockagent.data.working_parquet import source_is_file  # noqa: E402
from stockagent.live.tw_completed_session_source import (  # noqa: E402
    STOCK_CLOSE_SOURCES,
    qualified_stock_close_events,
    stock_close_max_date,
)


def _read_json(path: Path) -> dict:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"JSON receipt is not an object: {path}")
    return payload


def _inside_taiwan_market_hours(local_clock: time) -> bool:
    return time(9, 0) <= local_clock < time(13, 30)


@contextmanager
def _source_update_lock(root: Path):
    path = root.resolve().parent / ".locks" / "tw-public-refresh.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("canonical TW public source update is active") from exc
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _accepted_close_end_date(input_dir: Path, publication_root: Path) -> str | None:
    """Advance past a stale morning summary only with a verified close event."""

    close_dates: set[str] = set()
    for phase in ("close_initial", "close_final"):
        receipt = publication_root / phase / "latest.json"
        try:
            accepted = _read_json(receipt)
        except (OSError, ValueError, TypeError):
            continue
        summary = accepted.get("download_summary")
        if (
            accepted.get("status") != "ok"
            or accepted.get("phase") != phase
            or Path(str(accepted.get("live_root") or "")).resolve(strict=False)
            != input_dir.resolve(strict=False)
            or not isinstance(summary, dict)
            or summary.get("daily_close_ready") is not True
            or summary.get("blocking_failed_count") not in (0, "0")
            or summary.get("incomplete_count") not in (0, "0")
            or not set(STOCK_CLOSE_SOURCES)
            <= set(accepted.get("selected_datasets") or ())
        ):
            continue
        candidate = str(summary.get("end_date") or "")
        close_dates.add(candidate)
    if not close_dates and not (publication_root.parent / "events" / "latest.json").is_file():
        return None
    # The monitor's physical footer can be a retained legacy baseline. Use
    # the finalizer's logical, current-generation view of the official date.
    dates = {stock_close_max_date(input_dir / f"{name}.parquet") for name in STOCK_CLOSE_SOURCES}
    if len(dates) != 1 or None in dates:
        return None
    verified = dates.pop()
    if verified in close_dates or qualified_stock_close_events(
        publication_root, expected_date=verified, live_root=input_dir, dates_checked=True,
    ) is not None:
        return verified
    return None


def needs_rebuild(input_dir: Path, symbols_root: Path, output_path: Path) -> tuple[bool, str, bool]:
    download = _read_json(input_dir / "download_summary.json")
    if download.get("coverage_complete") is not True or int(download.get("blocking_failed_count", -1)) != 0:
        raise RuntimeError("TW public download receipt does not prove complete close-source coverage")
    complete_end = str(download.get("end_date") or "")
    if not complete_end:
        raise RuntimeError("TW public download receipt lacks end_date")
    accepted_close = _accepted_close_end_date(
        input_dir, REPO_ROOT / "artifacts/data_refresh/tw_public/publications"
    )
    target_end = max(complete_end, accepted_close or complete_end)
    # The completed-session finalizer explicitly permits non-blocking daily
    # publication lag after both official close files are present. Preserve
    # that exact build contract when a later macro archive is reconciled.
    allow_daily_publication_lag = target_end > complete_end
    try:
        prior = _read_json(output_path.with_suffix(".summary.json"))
    except (OSError, ValueError, UnicodeError):
        prior = {}
    previous_cutoff = _requested_feature_cutoff(prior)
    built_through = previous_cutoff.isoformat() if previous_cutoff else ""
    if not built_through and source_is_file(output_path):
        # Older feature producers did not record an explicit cutoff. Prefer
        # the effective logical table, never its preserved legacy file.
        built_through = stock_close_max_date(output_path) or ""
    if built_through and target_end < built_through:
        raise RuntimeError(
            f"TW public reconcile would regress feature coverage: "
            f"target={target_end} existing={built_through}"
        )
    compatible = _incremental_base_is_compatible(
        output_path,
        output_path.with_suffix(".summary.json"),
        market_symbol=DEFAULT_MARKET_SYMBOL,
        source_receipts=_source_content_receipts(input_dir),
        symbol_universe_receipt=_symbol_universe_receipt(symbols_root),
        allow_daily_publication_lag=allow_daily_publication_lag,
    )
    if compatible and built_through >= target_end:
        return False, target_end, allow_daily_publication_lag
    return True, target_end, allow_daily_publication_lag


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("data_tw_public"))
    parser.add_argument("--symbols-root", type=Path, default=Path("data_tw_public/stocks"))
    parser.add_argument("--output-path", type=Path, default=Path("data_tw_public/features/tw_public_stock_daily.parquet"))
    parser.add_argument(
        "--research-output-path", type=Path, default=None,
        help="Also refresh the separate estimated-vintage wide research table after canonical verification.",
    )
    parser.add_argument(
        "--research-macro-events-path", type=Path,
        default=Path("artifacts/data_quality/tw_public_provisional_macro/events.parquet"),
    )
    parser.add_argument(
        "--research-taifex-output-path", type=Path, default=None,
        help="Also refresh the separate TAIFEX-enriched local research ABI after the wide table.",
    )
    parser.add_argument(
        "--research-all-output-path", type=Path, default=None,
        help="Also refresh the all-observed research ABI after the TAIFEX table.",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--source-update-lock-held", action="store_true",
        help="Only the canonical archive orchestrator may use this while holding the producer lock.",
    )
    parser.add_argument(
        "--defer-market-hours", action="store_true",
        help="Timer catch-up must not run a full rebuild during the Taiwan stock session.",
    )
    args = parser.parse_args()
    if args.research_taifex_output_path is not None and args.research_all_output_path is None:
        args.research_all_output_path = args.research_taifex_output_path.with_name(
            "tw_public_research_all_2014_v3.parquet"
        )
    local_now = datetime.now(ZoneInfo("Asia/Taipei"))
    if args.defer_market_hours and _inside_taiwan_market_hours(local_now.time()):
        print("[tw-public-feature-reconcile] deferred=taiwan_market_hours", flush=True)
        return 0
    lock = (
        nullcontext()
        if args.dry_run or args.source_update_lock_held
        else _source_update_lock(args.input_dir)
    )
    try:
        with lock:
            rebuild, end_date, allow_lag = needs_rebuild(
                args.input_dir, args.symbols_root, args.output_path
            )
            print(
                f"[tw-public-feature-reconcile] rebuild={str(rebuild).lower()} "
                f"end_date={end_date} allow_daily_publication_lag={str(allow_lag).lower()}",
                flush=True,
            )
            if args.dry_run:
                return 0
            if rebuild:
                command = [
                    sys.executable, str(REPO_ROOT / "scripts/build_tw_public_training_features.py"),
                    "--input-dir", str(args.input_dir), "--symbols-root", str(args.symbols_root),
                    "--output-path", str(args.output_path), "--end-date", end_date,
                    "--incremental-auto",
                ]
                if allow_lag:
                    command.append("--allow-daily-publication-lag")
                try:
                    subprocess.run(command, cwd=REPO_ROOT, check=True)
                except subprocess.CalledProcessError as exc:
                    if exc.returncode != 75:
                        raise
                    # The builder proved no safe write admission. Release the
                    # source lease before the owner retries; do not certify a
                    # stale feature output or start its dependent consumers.
                    print("[tw-public-feature-reconcile] deferred=working_capacity", flush=True)
                    return 75
                rebuild_again, checked_end, checked_allow_lag = needs_rebuild(
                    args.input_dir, args.symbols_root, args.output_path
                )
                if rebuild_again or checked_end != end_date or checked_allow_lag != allow_lag:
                    raise RuntimeError("TW public feature receipt changed or remained stale after rebuild")
            if args.research_output_path is not None:
                # The research table consumes the provisional macro ledger,
                # which must be refreshed under the same source lock. A new
                # source release must not wait for a separate archive timer.
                subprocess.run(
                    [sys.executable, str(REPO_ROOT / "scripts/build_tw_public_provisional_macro.py"),
                     "--input-dir", str(args.input_dir),
                     "--output-path", str(args.research_macro_events_path),
                     "--source-update-lock-held"],
                    cwd=REPO_ROOT,
                    check=True,
                )
                subprocess.run(
                    [sys.executable, str(REPO_ROOT / "scripts/build_tw_public_research_features.py"),
                     "--input-dir", str(args.input_dir), "--base-path", str(args.output_path),
                     "--macro-events-path", str(args.research_macro_events_path),
                     "--output-path", str(args.research_output_path),
                     "--source-update-lock-held"],
                    cwd=REPO_ROOT,
                    check=True,
                )
                if args.research_taifex_output_path is not None:
                    subprocess.run(
                        [sys.executable, str(REPO_ROOT / "scripts/build_tw_public_research_taifex.py"),
                         "--base-path", str(args.research_output_path),
                         "--output-path", str(args.research_taifex_output_path)],
                        cwd=REPO_ROOT,
                        check=True,
                    )
                    if args.research_all_output_path is not None:
                        subprocess.run(
                            [sys.executable, str(REPO_ROOT / "scripts/build_tw_public_research_all_features.py"),
                             "--wide-path", str(args.research_taifex_output_path),
                             "--official-path", str(args.output_path),
                             "--output-path", str(args.research_all_output_path)],
                            cwd=REPO_ROOT,
                            check=True,
                        )
            elif args.research_taifex_output_path is not None:
                raise ValueError("--research-taifex-output-path requires --research-output-path")
            if args.research_all_output_path is not None and args.research_taifex_output_path is None:
                raise ValueError("--research-all-output-path requires --research-taifex-output-path")
    except RuntimeError as exc:
        if str(exc) != "canonical TW public source update is active":
            raise
        print("[tw-public-feature-reconcile] deferred=producer_busy", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
