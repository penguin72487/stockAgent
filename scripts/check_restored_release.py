"""Check a read-only, offline service restore using three independent hashes.

Run a separate trusted toolset with Python -I -S -B. Mount only the restored
releases/ as WORKSPACE/artifacts/operations/service_code_releases in an
otherwise empty read-only workspace. The two store directories must also
be read-only. This reads the local copy, never issues a remote acknowledgment.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.verify_release_capsule import _Once, _Parser, _root
from stockagent.data_sync.release_capsule_store import CapsulePin, CapsuleStore
from stockagent.live.service_release_readback import check_restored_release


def main(argv=None) -> int:
    parser = _Parser(
        description=__doc__, allow_abbrev=False, argument_default=argparse.SUPPRESS
    )
    for key in ("objects", "receipts", "workspace"):
        parser.add_argument("--" + key, required=True, type=_root, action=_Once)
    for key in ("raw-sha256", "receipt-sha256", "request-sha256"):
        parser.add_argument("--" + key, required=True, action=_Once)
    try:
        args = parser.parse_args(argv)
        report = check_restored_release(
            CapsuleStore(args.objects, args.receipts),
            pin=CapsulePin(args.raw_sha256, args.receipt_sha256),
            request_sha256=args.request_sha256,
            workspace=args.workspace,
        )
    except Exception:
        print("Offline service readback failed.", file=sys.stderr)
        return 2
    print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
