"""Prepare missing historical Yuanta responses without writing any published working table."""

import argparse
from datetime import datetime, timezone
import fcntl
import hashlib
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.download_tw_public_data import (
    OFFICIAL_ETF_ISSUER_HOLDINGS,
    _download_etf_issuer_holdings,
    _report_state,
    observed_taipei_day,
)


def historical_preparation_complete(root, spool, now):
    """The regular writer still checks new dates, new listings and the current publication."""
    name = OFFICIAL_ETF_ISSUER_HOLDINGS.name
    progress = _report_state(root / "state" / (name + ".progress.json"))
    if not (
        progress.get("scheduled")
        and progress.get("queried") == progress["scheduled"]
        and progress.get("remaining") == 0
        and progress.get("failed_waiting_retry") == 0
        and progress.get("funds_without_verified_dates") == []
    ):
        return False
    receipt = _report_state(spool / "accepted.json")
    try:
        checked = datetime.fromisoformat(progress["observed_at_utc"])
        pointer = (root / (name + ".parquet.source.json")).read_bytes()
        return (
            checked.tzinfo is not None
            and checked <= now
            and observed_taipei_day(checked.isoformat())
            == observed_taipei_day(now.isoformat())
            and receipt.get("working_rows") == progress.get("rows")
            and receipt.get("prepared_keys") == 0
            and hashlib.sha256(pointer).hexdigest()
            == receipt.get("working_head_sha256")
        )
    except (KeyError, ValueError, TypeError, OSError):
        return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stop-file", type=Path)
    options = parser.parse_args()
    folder = Path(os.environ["STOCKAGENT_YUANTA_ETF_RESPONSE_SPOOL"])
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / ".prepare.lock").open("a+") as owner:
        try:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        root = ROOT / "data_tw_public"
        if historical_preparation_complete(root, folder, datetime.now(timezone.utc)):
            print(
                "Historical Yuanta responses already accepted. New releases remain with the working-table owner.",
                flush=True,
            )
            return
        args = argparse.Namespace(
            prepare_issuer_responses=True,
            preparation_stop_file=options.stop_file,
            mode="daily",
            start_date="earliest",
            end_date="today",
            refresh=False,
            skip_raw=True,
            date_workers=20,
            retries=0,
            retry_backoff=1,
            timeout=15,
            verify_ssl=True,
            max_dates=None,
            max_background_seconds=430,
        )
        result = _download_etf_issuer_holdings(OFFICIAL_ETF_ISSUER_HOLDINGS, args, root)
        print(
            f"Yuanta preparation sent {result.fetched_dates} requests; {result.failed_dates} failures",
            flush=True,
        )


if __name__ == "__main__":
    main()
