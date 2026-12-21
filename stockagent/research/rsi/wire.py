"""Lossless JSON transport for the first study's pre-canonical Codex inputs.

Run the original pinned owner on a disposable serialization view. No stored
answer, test, validator, decision threshold, report or source is rewritten.
"""

from __future__ import annotations
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from .engine import file_sha, load, require, sha

GENESIS = "b8482f87ce71f3447223a26db0c6f3215090ef1beacab4fbb4406f5300e35e6c"
CLOSED = "b059c945df5266fe9fe86120e9d146f447f42da3653dae526e316060440bdcaa"
USAGE = (
    "input_tokens",
    "cached_input_tokens",
    "cache_write_input_tokens",
    "output_tokens",
    "reasoning_output_tokens",
)


def ordered(obj, keys):
    require(set(obj) == set(keys) and len(keys) == len(obj), "unexpected wire format")
    return {key: obj[key] for key in keys}


def order_only(name, data):
    """Restore CLI field order without consulting answers, challenge inputs or scoring keys."""
    obj = json.loads(data)
    if name == "manifest.json":
        b = obj["baseline"]
        b["prompt"] = ordered(b["prompt"], ("prompt", "style", "rule", "hypothesis"))
        b["prompt"]["rule"] = ordered(b["prompt"]["rule"], ("method", "floor"))
    elif name in ("astra/dev-0.json", "astra/dev-1.json"):
        payload = obj["payload"]
        payload["usage"] = ordered(payload["usage"], USAGE)
    elif name == "astra/mutation-1.json":
        payload = obj["payload"]
        payload["answer"] = ordered(
            payload["answer"], ("prompt", "hypothesis", "style", "rule")
        )
        payload["answer"]["rule"] = ordered(
            payload["answer"]["rule"], ("method", "floor")
        )
    else:
        return data
    wire = (
        json.dumps(
            obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode()
        + b"\n"
    )
    require(
        sha(json.loads(data)) == sha(json.loads(wire)), "input change beyond key order"
    )
    return wire


def verify_genesis(folder):
    """Check raw and transported representations, then invoke the unchanged, pinned auditor."""
    raw = folder.resolve()
    spec = load(raw / "manifest.json")
    require(
        sha(spec) == GENESIS and file_sha(raw / "closed.json") == CLOSED,
        "unsigned study",
    )
    closure = load(raw / "closed.json")
    source = raw.parent / "releases" / GENESIS
    for name, digest in spec["files"].items():
        require(file_sha(source / name) == digest, "frozen release changed")
        if name != "scripts/run_rsi_research.py":
            require(file_sha(Path(name)) == digest, "replay dependency changed")
    with tempfile.TemporaryDirectory(prefix="rsi-view-") as temp:
        view = Path(temp)
        different = []
        for name, digest in closure["receipts"].items():
            p = raw / name
            require(file_sha(p) == digest, "receipt drift")
            target = view / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(order_only(name, p.read_bytes()))
            if file_sha(target) != digest:
                different.append(name)
        projected = {name: file_sha(view / name) for name in closure["receipts"]}
        (view / "closed.json").write_text(json.dumps(dict(closure, receipts=projected)))
        # Loader paths only. No overriding the audit, the engine or its hash checks.
        code = """import sys, json, runpy
from pathlib import Path
sys.path.insert(0,sys.argv[1])
import stockagent.prompt_peer
runner=runpy.run_path("scripts/run_rsi_research.py",run_name="frozen_owner")
print(json.dumps(runner["audit"](Path(sys.argv[2]),runner["load"](runner["CONFIG"]))))"""
        raw_output = subprocess.check_output(
            [sys.executable, "-I", "-B", "-c", code, str(Path.cwd()), str(view)],
            cwd=source,
            timeout=60,
        )
        result = json.loads(raw_output)
        require(
            result["verified"] == closure["report"] == sha(load(raw / "report.json"))
            and result["new_calls"] == 0,
            "different report",
        )
        return dict(result, serialization_only=sorted(different), raw_pin=CLOSED)
