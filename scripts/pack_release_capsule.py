"""Build a pinned offline package from read-only release directories.

Supply canonical compact sorted JSON without a trailing newline, for example
{"releases":{"<release>":"<receipt SHA-256>"},"schema":1,"ui_owners":{}}.
Include all UI owners, even those already selected as releases. Use a
separate trusted request digest. Scratch and its only children, objects and
receipts, must be pre-created mode 0700, empty or an exact retry. Preserve
the output pins independently. No upload, service acceptance or retirement.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stockagent.live.service_release_capsule import pack_release_capsule


def main(argv=None) -> int:
    import argparse

    class Parser(argparse.ArgumentParser):
        def error(self, message):
            raise ValueError("invalid sender arguments")

    parser = Parser(description=__doc__, allow_abbrev=False)
    for opt in ("workspace-root", "request", "request-sha256", "scratch-root"):
        parser.add_argument("--" + opt, required=True, action="append")
    try:
        args = vars(parser.parse_args(argv))
        if any(len(v) != 1 for v in args.values()):
            raise ValueError("ambiguous option")
        values = {k: v[0] for k, v in args.items()}
        for key in ("workspace_root", "request", "scratch_root"):
            value = values[key]
            path = Path(value)
            if not path.is_absolute() or str(path) != value or ".." in path.parts:
                raise ValueError("expected canonical absolute path")
            values[key] = path
        report = pack_release_capsule(**values)
    except Exception:
        print("Offline service capsule build failed.", file=sys.stderr)
        return 2
    print(json.dumps(report, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
