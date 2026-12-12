"""Check or recover an offline service tree from a separately trusted pin.

Use an isolated copy of this tool and its dependencies, never the received
code. The expected workspace is the original absolute name, not a local
input or destination. Without --destination no service tree is created.
With it, use exclusive private scratch and give the owner a read-only view
of releases/ for separate verification. No service is installed or started.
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
from stockagent.live.service_release_restore import restore_release_capsule


def main(argv=None) -> int:
    parser = _Parser(
        description=__doc__, allow_abbrev=False, argument_default=argparse.SUPPRESS
    )
    for key in ("objects", "receipts", "expected-workspace", "destination"):
        parser.add_argument(
            "--" + key, required=key != "destination", type=_root, action=_Once
        )
    for key in ("raw-sha256", "receipt-sha256"):
        parser.add_argument("--" + key, required=True, action=_Once)
    parser.add_argument("--workers", choices=tuple("12345678"), action=_Once)
    try:
        args = parser.parse_args(argv)
        report = restore_release_capsule(
            CapsuleStore(args.objects, args.receipts),
            pin=CapsulePin(args.raw_sha256, args.receipt_sha256),
            expected_workspace=args.expected_workspace,
            destination=getattr(args, "destination", None),
            workers=int(getattr(args, "workers", 1)),
        )
    except Exception:
        print("Offline service tree verification or recovery failed.", file=sys.stderr)
        return 2
    print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
