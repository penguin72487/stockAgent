#!/usr/bin/env python3
"""Refresh verified Taiwan macro release originals, then reconcile training features.

DGBAS and CBC use independent hosts, so they run concurrently. CBC archives
share a host and are deliberately serialized. A failed archive cannot advance
the model-facing feature table; the prior atomic Parquet remains in place.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from zoneinfo import ZoneInfo


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.release_archive_io import read_release_resume_state  # noqa: E402

ARCHIVES = ("dgbas_release_vintages", "cbc_fx_reserve_release_vintages",
            "cbc_money_release_vintages", "cbc_overnight_official_pages")
SCRIPTS = {
    "dgbas_release_vintages": "download_tw_dgbas_release_archive.py",
    "cbc_fx_reserve_release_vintages": "download_tw_cbc_fx_release_archive.py",
    "cbc_money_release_vintages": "download_tw_cbc_money_release_archive.py",
    "cbc_overnight_official_pages": "download_tw_cbc_overnight_pages.py",
}


class SourceUpdateLockBusy(RuntimeError):
    """The source writer is busy; retry without making any provider calls."""


RESEARCH_CAPACITY_WAIT = 76  # Wait for the normal timer; do not repeat the strict/remote stages after 5s.


def _money_recent_pages(root: Path, *, full_index: bool) -> int:
    if full_index:
        return 0
    # Planning hint only. The collector revalidates every pinned source under
    # its writer lock; a checkpoint never changes current health/completeness.
    return 2 if read_release_resume_state(root, "cbc_money_release_vintages") else 0


def _mof_recent_pages(root: Path) -> int:
    if datetime.now(ZoneInfo("Asia/Taipei")).weekday() == 6:
        return 0
    try:
        state = json.loads((root / "state/mof_macro_release_dates.json").read_text(
            encoding="utf-8"
        ))
        if state.get("full_history_scanned") and "tax_pdf_fallback" in state:
            return 2
    except (OSError, ValueError, TypeError):
        pass
    return 0


def _command(name: str, root: Path, *, money_recent_pages: int) -> list[str]:
    command = [sys.executable, str(REPO_ROOT / "downloader" / SCRIPTS[name]),
               "--output-dir", str(root)]
    if name != "cbc_overnight_official_pages":
        command += ["--workers", "4"]
    if name == "dgbas_release_vintages":
        command += ["--request-interval", "1.0"]
    elif name == "cbc_fx_reserve_release_vintages":
        command += ["--request-interval", "0.25"]
    elif name == "cbc_money_release_vintages":
        command += ["--request-interval", "0.25", "--recent-pages", str(money_recent_pages)]
    else:
        command += ["--request-interval", "0.5", "--recent-pages", "0" if money_recent_pages == 0 else "10",
                    "--source-update-lock-held"]
    return command


@contextmanager
def _source_update_lock(root: Path, *, wait_seconds: float = 120.0):
    # Share the canonical TW-public producer lock with the completed-session
    # finalizer and publication sweep. An overlapping build must never take a
    # source receipt while originals are being promoted underneath it.
    path = root.parent / ".locks" / "tw-public-refresh.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as handle:
        started = time.monotonic()
        while True:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as exc:
                if time.monotonic() - started >= wait_seconds:
                    raise SourceUpdateLockBusy(
                        "Taiwan public source update remained busy after "
                        f"{wait_seconds:g} seconds; retry later"
                    ) from exc
                remaining = wait_seconds - (time.monotonic() - started)
                time.sleep(min(0.1, max(0.0, remaining)))
        try:
            print(
                "[tw-public-release-archives] "
                f"source_lock_wait_seconds={time.monotonic() - started:.3f}",
                flush=True,
            )
            # A producer may have held the lock across the protected opening
            # boundary. Recheck after acquisition, not only at systemd start.
            subprocess.run(
                ["/usr/bin/bash", str(REPO_ROOT / "scripts" /
                 "run_outside_tw_opening_resource_window.sh"),
                 "--minimum-runway-minutes", "45"],
                cwd=REPO_ROOT,
                check=True,
            )
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _refresh_strict(root: Path, commands: dict[str, list[str]]) -> int:
    def run(name: str) -> None:
        subprocess.run(commands[name], cwd=REPO_ROOT, check=True)

    failures: list[str] = []
    with ThreadPoolExecutor(max_workers=2) as pool:
        dgbas = pool.submit(run, "dgbas_release_vintages")
        for name in ("cbc_fx_reserve_release_vintages", "cbc_money_release_vintages",
                     "cbc_overnight_official_pages"):
            try:
                run(name)
            except subprocess.CalledProcessError as exc:
                failures.append(f"{name}: exit {exc.returncode}")
        try:
            dgbas.result()
        except subprocess.CalledProcessError as exc:
            failures.append(f"dgbas_release_vintages: exit {exc.returncode}")
    if failures:
        raise RuntimeError("official release refresh failed: " + "; ".join(failures))

    # Annual CBC FX pages are mostly static; scan on first acquisition and
    # weekly thereafter, not three times each trading day.
    annual_path = root / "supplemental/cbc_usdtwd_annual_pages.parquet"
    if not annual_path.is_file() or datetime.now(ZoneInfo("Asia/Taipei")).weekday() == 6:
        subprocess.run(
            [sys.executable, str(REPO_ROOT / "downloader" /
             "download_tw_cbc_fx_annual_pages.py"),
             "--output-dir", str(root), "--request-interval", "0.5",
             "--source-update-lock-held"],
            cwd=REPO_ROOT, check=True,
        )

    audit = [sys.executable, str(REPO_ROOT / "scripts" /
            "audit_tw_official_release_archives.py"), "--root", str(root),
             "--require-complete"]
    subprocess.run(audit, cwd=REPO_ROOT, check=True)
    reconcile = [sys.executable, str(REPO_ROOT / "scripts" /
                 "reconcile_tw_public_training_features.py"),
                 "--input-dir", str(root), "--symbols-root", str(root / "stocks"),
                 "--output-path", str(root / "features" / "tw_public_stock_daily.parquet"),
                 "--defer-market-hours", "--source-update-lock-held"]
    try:
        subprocess.run(reconcile, cwd=REPO_ROOT, check=True)
    except subprocess.CalledProcessError as exc:
        if exc.returncode != 75:
            raise
        print("[tw-public-release-archives] deferred=feature_working_capacity", flush=True)
        return 75
    return 0


def report_archive_progress(milestone: str) -> None:
    """Extend the existing oneshot deadline only after real work and outside the opening window."""
    if os.getenv('STOCKAGENT_TW_RELEASE_PROGRESS') != '1' or not os.getenv('NOTIFY_SOCKET'):
        return
    from scripts.check_outside_tw_opening_resource_window import evaluate
    from stockagent.live.service_notify import notify_systemd
    if evaluate(datetime.now(ZoneInfo('Asia/Taipei')), minimum_runway_minutes=45)['allowed']:
        notify_systemd(f'EXTEND_TIMEOUT_USEC={45 * 60 * 1_000_000}\nSTATUS={milestone}')


def _refresh_research(root: Path) -> None:
    # MOF is a separate host and only enriches the research-only publication
    # ledger. A failure here cannot roll back the already-audited strict table.
    # Each original has its own completion receipt and native collector lock.
    # Never hold the TW writer between independent completed publications.
    # Consumers still take the same lease; no half-written source is exposed.
    for script in ("download_tw_mof_macro_release_dates.py",
                   "download_tw_mof_trade_release_values.py", "download_tw_mof_release_archive.py"):
        with _source_update_lock(root):
            cmd = [sys.executable, str(REPO_ROOT / "downloader" / script),
                   "--output-dir", str(root), "--request-interval", "0.5", "--source-update-lock-held"]
            if script == "download_tw_mof_macro_release_dates.py":
                cmd.extend(("--recent-pages", str(_mof_recent_pages(root))))
            elif script == "download_tw_mof_release_archive.py" and datetime.now(ZoneInfo("Asia/Taipei")).weekday() == 6:
                cmd.append("--full-recheck")
            subprocess.run(cmd, cwd=REPO_ROOT, check=True)
    report_archive_progress('MOF original-release archive checked')
    # Unlike the independent collectors these builders consume one another's
    # outputs. Read and publish this whole chain under a single generation.
    with _source_update_lock(root):
        _publish_research_features(root)


def _publish_research_features(root: Path) -> None:
    # MOF's latest original-release clock may refine the provisional ledger.
    # Refresh it only after all original archives, then publish the separate
    # wide research table without altering the strict PIT feature contract.
    subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" /
         "build_tw_public_provisional_macro.py"),
         "--input-dir", str(root), "--source-update-lock-held"],
        cwd=REPO_ROOT, check=True,
    )
    subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" /
         "build_tw_public_research_features.py"),
         "--input-dir", str(root),
         "--base-path", str(root / "features" / "tw_public_stock_daily.parquet"),
         "--output-path", str(root / "features" / "tw_public_research_wide_2014_v1.parquet"),
         "--source-update-lock-held"],
        cwd=REPO_ROOT, check=True,
    )
    subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" /
         "build_tw_public_research_taifex.py"),
         "--base-path", str(root / "features" / "tw_public_research_wide_2014_v1.parquet")],
        cwd=REPO_ROOT, check=True,
    )
    report_archive_progress('TAIFEX research inputs reconciled')
    subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" /
         "build_tw_public_research_all_features.py"),
         "--official-path", str(root / "features" / "tw_public_stock_daily.parquet")],
        cwd=REPO_ROOT, check=True,
    )


def _refresh(root: Path, commands: dict[str, list[str]]) -> int:
    # The audited strict table is already a complete publication here. Let
    # queued close/read work proceed before the optional wide research rebuild.
    # The wide stage still reacquires the same lease and reads the current
    # accepted inputs under it; no stage carries a mutable snapshot across it.
    with _source_update_lock(root):
        strict_result = _refresh_strict(root, commands)
    if strict_result == 75:
        return 75
    report_archive_progress('Official release archives and strict features checked')
    try:
        _refresh_research(root)
    except subprocess.CalledProcessError as exc:
        if (exc.returncode != 75 or not isinstance(exc.cmd, list) or len(exc.cmd) < 2
                or Path(exc.cmd[1]) != REPO_ROOT / "scripts/build_tw_public_research_features.py"):
            raise
        print("[tw-public-release-archives] deferred=research_capacity; strict_features_already_checked=true",
              flush=True)
        return RESEARCH_CAPACITY_WAIT
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("data_tw_public"))
    parser.add_argument("--full-index", action="store_true",
                        help="Scan every CBC money index page; use weekly to catch old-page additions.")
    parser.add_argument("--auto-full-sunday", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    root = args.output_dir.resolve()
    full_index = args.full_index or (
        args.auto_full_sunday and datetime.now(ZoneInfo("Asia/Taipei")).weekday() == 6
    )
    recent_pages = _money_recent_pages(root, full_index=full_index)
    commands = {name: _command(name, root, money_recent_pages=recent_pages)
                for name in ARCHIVES}
    if args.dry_run:
        print(json.dumps({"full_index": full_index, "commands": commands},
                         ensure_ascii=False, indent=2))
        return 0
    try:
        return _refresh(root, commands)
    except SourceUpdateLockBusy as exc:
        # Contention and strict feature capacity use the existing short retry.
        # Research capacity instead returns to the normal timer (76).
        print(str(exc), file=sys.stderr)
        return 75


if __name__ == "__main__":
    raise SystemExit(main())
