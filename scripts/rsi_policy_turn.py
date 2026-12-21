"""Penguin coordinator. One user request can produce one frozen architecture study."""

from __future__ import annotations
import argparse
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile

from stockagent.prompt_peer import resolve_peer
from stockagent.research.rsi.engine import require, file_sha, load, put, encode
from scripts import check_rsi_trading as check, propose_rsi_architecture as architect

BASE = "dea733a24465873e548d8b170f5d889fd3ac6ad805e8b8b10dc96890c98fbf11"
CONFIG = Path("configs/research/rsi_numeric_policy.json")
REMOTE_SOURCE = "artifacts/operations/rsi-policy-20261221/source-v2"
INITIAL = "numeric-20261221"
ROOT = Path("artifacts/operations/rsi-policy-turns")
LAUNCHER = Path("scripts/rsi_numeric_peer.py")


def valid(turn):
    require(
        turn == INITIAL or re.fullmatch(r"study-[a-z0-9][a-z0-9_-]{1,42}", turn),
        "supply study-<name> for a new numeric run",
    )
    return turn


def configuration(turn):
    valid(turn)
    require(
        file_sha(CONFIG)
        == "1443794cd057f9f9693c2f226a4339b45c7449e933ca20cf6cc634cc7029c2af",
        "base changed",
    )
    c = load(CONFIG)
    if turn != INITIAL:
        c["designs"].update(load(ROOT / turn / "registry.json")["designs"])
        c["artifacts"] = "artifacts/markets/tw_rsi_" + turn
    return c


def prior(turn):
    cfg = configuration(turn)
    return {
        name: architect.project(cfg["designs"][name]) for name in ("design0", "design1")
    }


def remote(peer, query):
    # Only reviewed source and validated column/operator names, never generated code or model weights.
    program = LAUNCHER.read_bytes()
    require(
        hashlib.sha256(program).hexdigest() == query["launcher"], "launcher changed"
    )
    raw = (
        program
        + b"\nprint(json.dumps(run(json.loads("
        + repr(encode(query)).encode()
        + b"))))\n"
    )
    script = f"""set -eu; cd /root/stockAgent; umask 077
    export FINTECH_ENV_PATH="$(jq -er .prefix artifacts/operations/futures-clock-forward-20261208/runtime-selection.json)"
    source scripts/runtime_env.sh
    export CUDA_VISIBLE_DEVICES='' PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 POLARS_MAX_THREADS=1
    export PYTHONPATH="$PWD/{REMOTE_SOURCE}:$PWD/{REMOTE_SOURCE}/scripts"
    run_fintech_python -B -P -"""
    out = subprocess.run(
        peer.command(script),
        input=raw,
        stdout=subprocess.PIPE,
        check=True,
        timeout=1800,
    )
    return json.loads(out.stdout.splitlines()[-1])


def retrieve(peer, cfg, expected):
    target = Path(cfg["artifacts"])
    target.parent.mkdir(exist_ok=True, parents=True)
    if target.exists():
        require(check.audit(target, cfg)["report"] == expected, "different local model")
        return
    stage = Path(tempfile.mkdtemp(prefix=".numeric-", dir=target.parent))
    with subprocess.Popen(
        peer.command(
            f"cd /root/stockAgent/{target} && tar -cf - --exclude=owner.lock ."
        ),
        stdout=subprocess.PIPE,
    ) as proc:
        size = 0
        with tarfile.open(fileobj=proc.stdout, mode="r|") as archive:
            for item in archive:
                if item.isdir():
                    continue
                name = Path(item.name)
                size += item.size
                require(
                    item.isfile()
                    and 0 <= item.size < 2**22
                    and size < 2**27
                    and not name.is_absolute()
                    and ".." not in name.parts
                    and name.suffix == ".json",
                    "unknown artifact",
                )
                dst = stage / name
                dst.parent.mkdir(parents=True, exist_ok=True)
                with dst.open("xb") as stream:
                    stream.write(archive.extractfile(item).read())
        require(proc.wait(timeout=30) == 0, "partial copy")
    require(check.audit(stage, cfg)["report"] == expected, "engines disagree")
    stage.rename(target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["plan", "run", "audit", "replay", "probe"])
    parser.add_argument("--turn", required=True)
    parser.add_argument("--parent", default=INITIAL)
    parser.add_argument("--expect-instance")
    args = parser.parse_args()
    turn = valid(args.turn)
    args.ssh_target = args.ssh_port = args.identity_file = None
    os.umask(0o077)
    if args.action == "audit":
        cfg = configuration(turn)
        outcome = check.audit(Path(cfg["artifacts"]), cfg)
        print(json.dumps(outcome, allow_nan=False, sort_keys=True))
        return
    require(
        turn != INITIAL,
        "the initial run is closed; audit it or choose a fresh study name",
    )
    previous = prior(valid(args.parent))
    if args.action == "plan":
        print(
            json.dumps(
                dict(
                    turn=turn,
                    existing=(ROOT / turn / "registry.json").exists(),
                    parent=args.parent,
                    previous=previous,
                    external_calls=0,
                    modifies_trading=False,
                    role="Codex proposes only numeric model structure",
                )
            )
        )
        return
    peer = resolve_peer(args)
    require(
        peer.instance == args.expect_instance == "64811964",
        "revalidate release on a new host",
    )
    if args.action == "probe":
        print(
            json.dumps(
                remote(
                    peer,
                    dict(
                        base=BASE,
                        turn=turn,
                        designs=previous,
                        launcher=file_sha(LAUNCHER),
                        mode="plan",
                    ),
                )
            )
        )
        return
    folder = ROOT / turn
    folder.mkdir(exist_ok=True, parents=True)
    with (folder / "owner.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        p = folder / "registry.json"
        if not p.exists():
            require(args.action == "run", "no such release")
            designs = architect.build(folder / "design", previous)
            put(
                p,
                dict(
                    base=BASE,
                    turn=turn,
                    parent=args.parent,
                    designs=designs,
                    launcher=file_sha(LAUNCHER),
                ),
            )
        reg = load(p)
        require(
            reg["turn"] == turn
            and reg["base"] == BASE
            and reg["parent"] == args.parent
            and reg["launcher"] == file_sha(LAUNCHER),
            "architecture or lineage changed",
        )
        require(
            reg["designs"] == load(folder / "design" / "architectures.json"),
            "altered architecture",
        )
        clean = {name: architect.project(spec) for name, spec in reg["designs"].items()}
        require(
            clean == reg["designs"] and set(clean) == {"design0", "design1"},
            "only structures allowed",
        )
        cfg = configuration(turn)
        q = dict(base=BASE, turn=turn, designs=clean, launcher=file_sha(LAUNCHER))
        preview = remote(peer, dict(q, mode="plan"))
        require(preview["folder"] == cfg["artifacts"], "foreign destination")
        if (folder / "binding.json").exists():
            require(load(folder / "binding.json") == preview, "changed binding")
        else:
            put(folder / "binding.json", preview)
        receipt = remote(peer, dict(q, mode=args.action))
        require(
            receipt["registry"] == preview["binding"]
            and receipt["replayed"] == 20
            and not receipt["financial_admission"],
            "failed review",
        )
        retrieve(peer, cfg, receipt["report"])
        put(folder / "verified.json", receipt)
        print(json.dumps(receipt))


if __name__ == "__main__":
    main()
