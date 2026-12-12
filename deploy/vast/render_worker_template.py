#!/usr/bin/env python3
"""Render the readable, checkout-free On-start Script for a private Vast template."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shlex
import sys


HERE = Path(__file__).resolve().parent
PROFILE = HERE / "worker-template.json"
ONSTART = HERE / "worker-onstart.sh.in"
PROBE = HERE.parents[1] / "stockagent/cuda_probe.py"
HEREDOC = "STOCKAGENT_VAST_PROBE_PY"


def render_onstart(profile: dict, *, min_gpus: int = 1, min_free_gib: int = 1) -> str:
    if min_gpus < 1 or min_free_gib < 1:
        raise ValueError("minimum GPU count and minimum free GiB must both be positive")
    probe = PROBE.read_text(encoding="utf-8").rstrip("\n")
    if HEREDOC in probe.splitlines():
        raise ValueError("CUDA probe source conflicts with the shell here-document delimiter")
    fields = {
        "IMAGE_REF": profile["image_path_tag"],
        "IMAGE_DIGEST": profile["registry_amd64_manifest_sha256"],
        "LOG_DIRECTORY": profile["log_directory"],
        "IMAGE_PYTHON": profile["image_python"],
        "WORKSPACE": profile["workspace"],
        "MIN_GPUS": min_gpus,
        "MIN_FREE_GIB": min_free_gib,
        "TORCH_VERSION": profile["torch_version"],
        "TORCH_CUDA": profile["torch_cuda"],
    }
    script = ONSTART.read_text(encoding="utf-8")
    for field, value in fields.items():
        script = script.replace(f"@{field}@", shlex.quote(str(value)))
    return script.replace("@CUDA_PROBE_SOURCE@", probe)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--min-gpus", type=int, default=1, help="minimum executable GPU count (default: 1)")
    parser.add_argument("--min-free-gib", type=int, default=1, help="workspace free-space floor (default: 1 GiB)")
    parser.add_argument("--output", type=Path, help="new output file; default writes to stdout for pasting")
    args = parser.parse_args()
    try:
        profile = json.loads(PROFILE.read_text(encoding="utf-8"))
        script = render_onstart(profile, min_gpus=args.min_gpus, min_free_gib=args.min_free_gib)
        if args.output is None:
            sys.stdout.write(script)
        else:
            os.umask(0o077)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            with args.output.open("x", encoding="utf-8") as stream:
                stream.write(script)
            print(args.output)
    except (KeyError, OSError, ValueError) as exc:
        parser.exit(2, f"cannot render Vast worker template: {exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
