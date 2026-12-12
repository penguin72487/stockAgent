#!/usr/bin/env python3
"""Install the canonical SDK maintenance timer; do not restart broker owners."""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_text


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--with-us-history", action="store_true",
                        help="Also install the US read-only history worker and its hourly timer")
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise PermissionError("system SDK maintenance requires root")
    owners = ["sdk-maintenance"]
    if args.with_us_history:
        owners.append("us-history")
    paths = []
    for name in (f"stockagent-shioaji-{owner}.{suffix}" for owner in owners for suffix in ("service", "timer")):
        body = (ROOT / "deploy/systemd" / f"{name}.in").read_text().replace("__REPO_ROOT__", str(ROOT))
        path = Path("/etc/systemd/system") / name
        stem, suffix = name.rsplit(".",1)
        marker = ("scripts/run_" + stem.removeprefix("stockagent-").replace("-","_") + ".sh"
                  if suffix == "service" else f"Unit={stem}.service")
        if path.exists() and marker not in path.read_text():
            raise ValueError("existing unit belongs to another installer")
        atomic_write_text(path, body)
        path.chmod(0o644)
        paths.append(str(path))
    subprocess.run(["systemd-analyze", "verify", *paths], check=True)
    subprocess.run(["systemctl", "daemon-reload"], check=True)
    for owner in owners:
        timer = f"stockagent-shioaji-{owner}.timer"
        subprocess.run(["systemctl", "enable", "--now", timer], check=True)
        subprocess.run(["systemctl", "is-active", "--quiet", timer], check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
