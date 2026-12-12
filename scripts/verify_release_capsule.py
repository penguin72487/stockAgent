"""Check a separately pinned offline service capsule using only the standard library.

Use Python -I -S -B with this file under scripts/ and the sibling
stockagent/data_sync/{release_capsule,release_capsule_store,release_capsule_verify}.py
modules from a trusted distribution. Never import from the received media.
An optional ZIP still requires the original owner verifier before use.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stockagent.data_sync.release_capsule_store import CapsulePin, CapsuleStore
from stockagent.data_sync.release_capsule_verify import verify_release_capsule


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError("invalid arguments")


class _Once(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if hasattr(namespace, self.dest):
            raise ValueError("ambiguous option")
        setattr(namespace, self.dest, values)


def _root(value):
    path = Path(value)
    if not path.is_absolute() or str(path) != value or ".." in path.parts:
        raise ValueError("expected canonical absolute path")
    return path


def main(argv=None) -> int:
    parser = _Parser(
        description=__doc__, allow_abbrev=False, argument_default=argparse.SUPPRESS
    )
    for option in ("objects", "receipts", "restore-dir"):
        parser.add_argument(
            "--" + option,
            required=option != "restore-dir",
            action=_Once,
            type=_root,
            help="Existing disjoint absolute private directory (0700)",
        )
    for option in ("raw-sha256", "receipt-sha256"):
        parser.add_argument(
            "--" + option,
            required=True,
            action=_Once,
            help="Separately trusted lowercase SHA-256",
        )
    try:
        args = parser.parse_args(argv)
        result = verify_release_capsule(
            CapsuleStore(args.objects, args.receipts),
            pin=CapsulePin(args.raw_sha256, args.receipt_sha256),
            restore_dir=getattr(args, "restore_dir", None),
        )
    except Exception:
        # Never echo paths, untrusted metadata, pin arguments or decoder traces.
        print("Offline release capsule verification failed.", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
