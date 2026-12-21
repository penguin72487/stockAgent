"""Research-system qualification. No trading, model training or infrastructure API."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from stockagent.research.rsi.engine import Engine, ROOT, pinned, require, load


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=["plan", "run", "status", "verify", "rollback", "restore"]
    )
    parser.add_argument(
        "--generations",
        type=int,
        help="stop between generations, within the existing budget",
    )
    args = parser.parse_args()
    if args.generations is not None and (args.command != "run" or args.generations < 1):
        parser.error("only run accepts a positive generation count")
    spec = pinned()
    if args.command == "plan":
        print(json.dumps(spec, indent=2))
        return
    if args.command == "status":
        s = load(ROOT / "state.json")
        print(
            json.dumps(
                dict(
                    calls=len(s["billed"]),
                    receipts=len(s["records"]),
                    generations=len(s["generations"]),
                    head=s["head"],
                    finished=(ROOT / "review.json").exists(),
                    releases=s["releases"],
                )
            )
        )
        return
    if args.command != "verify":
        require(
            os.environ.get("CONTAINER_ID") == "64811964"
            and os.environ.get("CUDA_VISIBLE_DEVICES") == "",
            "run on the enrolled compute host without accelerators",
        )
    os.umask(0o077)
    if args.command == "run":
        ROOT.mkdir(exist_ok=True, parents=True)
    with (ROOT / "engine.lock").open("ab" if args.command == "run" else "rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        readonly = args.command != "run"
        engine = Engine(ROOT, spec, readonly=readonly)
        receipt = engine.run(args.generations)
        if args.command in ("rollback", "restore"):
            engine.readonly = False
            receipt = engine.switch(args.command == "rollback")
        print(
            json.dumps(dict(receipt=receipt, reused=engine.reused), ensure_ascii=False)
        )


if __name__ == "__main__":
    main()
