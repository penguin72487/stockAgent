#!/usr/bin/env python3
"""Merge custom Codex skills with an SSH peer; default plans and writes receipts."""
from __future__ import annotations

import argparse
import base64
import fcntl
import json
from pathlib import Path
import shlex
import subprocess
import sys
import uuid
from datetime import datetime, timezone

import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.prompt_peer import add_peer_arguments, resolve_peer
from stockagent.remote_ssh import validate_remote_absolute
from stockagent.skill_sync import CONTRACT, SkillSyncError, content, inventory, install, key_parts, merge_files


def validate_entrypoints(files: dict) -> None:
    names = set()
    for key, item in files.items():
        scope, name, member = key.split("/", 2)
        if member != "SKILL.md":
            continue
        text = content(item).decode("utf-8")
        if not text.startswith("---\n") or len(text.split("---", 2)) != 3:
            raise SkillSyncError(f"invalid skill frontmatter: {key}")
        try:
            meta = yaml.safe_load(text.split("---", 2)[1])
        except yaml.YAMLError as exc:
            raise SkillSyncError(f"invalid skill YAML: {key}") from exc
        if (not isinstance(meta, dict) or meta.get("name") != name
                or not isinstance(meta.get("description"), str) or not meta["description"].strip()):
            raise SkillSyncError(f"skill identity or description invalid: {key}")
        if name in names:
            raise SkillSyncError(f"duplicate skill identity across scopes: {name}")
        names.add(name)


def pending_retirements(path: Path, peer: dict) -> dict[str, str]:
    """Read only explicit decisions for this peer. The ordinary union remains the default."""
    if path.is_symlink():
        raise SkillSyncError("retirement manifest cannot be a symlink")
    if not path.exists():
        return {}
    plan = json.loads(path.read_text())
    if not isinstance(plan, dict) or plan.get("peer") != peer:
        raise SkillSyncError("retirement manifest belongs to another peer or path mapping")
    members = plan.get("members")
    if not isinstance(members, dict) or not members:
        raise SkillSyncError("empty or invalid retirement manifest")
    for key, digest in members.items():
        key_parts(key)
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise SkillSyncError(f"invalid retirement SHA-256: {key}")
    return members


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    add_peer_arguments(p)
    p.add_argument("--local-user-root", default=str(Path.home() / ".codex/skills"))
    p.add_argument("--local-repo-root", default=str(ROOT / ".agents/skills"))
    p.add_argument("--remote-user-root", default="/root/.codex/skills")
    p.add_argument("--remote-repo-root", default="/root/stockAgent/.agents/skills")
    p.add_argument("--state-root", type=Path, help="Override the instance-specific synchronization state")
    p.add_argument("--reviewed-plan", type=Path, help="Require an exact match to this preview directory")
    p.add_argument("--output", type=Path, required=True, help="new receipt directory")
    p.add_argument("--apply", action="store_true")
    args = p.parse_args()
    connection = resolve_peer(args)
    if args.state_root is None:
        name = f"vastai1T-{connection.instance}" if connection.instance else "vastai1T"
        args.state_root = Path.home() / ".codex/skill-sync" / name
    local_roots = {"user": args.local_user_root, "repo": args.local_repo_root}
    remote_roots = {"user": validate_remote_absolute(args.remote_user_root, "remote user skills"),
                    "repo": validate_remote_absolute(args.remote_repo_root, "remote repo skills")}
    args.output.mkdir(parents=True, exist_ok=False)
    args.state_root.mkdir(parents=True, exist_ok=True)
    with (args.state_root / "owner.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        peer = {**connection.identity(), "local_roots": local_roots, "remote_roots": remote_roots}
        baseline = args.state_root / "base.json"
        state = json.loads(baseline.read_text()) if baseline.exists() else {}
        if state and (state.get("contract") != CONTRACT or state.get("peer") != peer):
            raise SkillSyncError("baseline belongs to another peer or path mapping")
        pending = args.state_root / "pending-retirements.json"
        retired = pending_retirements(pending, peer)
        base = state.get("files", {})
        # This fixed, stdlib-only implementation runs on the peer without installing code or dependencies.
        source = base64.b64encode((ROOT / "stockagent/skill_sync.py").read_bytes()).decode()
        program = f"import base64;exec(base64.b64decode({source!r}));rpc()"
        command = "python3 -c " + shlex.quote(program)
        ssh = connection.command(command)

        def call(action: str, **values) -> dict:
            request = {"contract": CONTRACT, "action": action, "roots": remote_roots, **values}
            r = subprocess.run(ssh, input=json.dumps(request), text=True, capture_output=True, timeout=60)
            if r.returncode:
                raise SkillSyncError(f"peer action failed: {r.stderr[-2000:]}")
            # Some Vast login wrappers print a welcome banner before the one JSON response.
            lines = [line for line in r.stdout.splitlines() if line.startswith('{"contract":')]
            if len(lines) != 1:
                raise SkillSyncError("missing or ambiguous peer response")
            result = json.loads(lines[0])
            if result.get("contract") != CONTRACT:
                raise SkillSyncError("peer response contract mismatch")
            return result

        local = inventory(local_roots)
        remote = call("inventory")["files"]
        snapshot = {"peer": peer, "local": local, "remote": remote, "base": base, "retirements": retired}
        atomic_write_json(args.output / "before.json", snapshot)
        if args.reviewed_plan:
            previous = json.loads((args.reviewed_plan / "receipt.json").read_text())
            before = json.loads((args.reviewed_plan / "before.json").read_text())
            if previous.get("state") != "planned" or previous.get("apply") or snapshot != before:
                raise SkillSyncError("peer, skills, baseline or retirements changed since review; preview again")
        merged, conflicts = merge_files(local, remote, base, retirements=retired)
        changes = {"local": [k for k in merged if merged[k] != local.get(k)],
                   "remote": [k for k in merged if merged[k] != remote.get(k)]}
        if not conflicts:
            changes["remote"].extend(sorted(retired.keys() & remote.keys()))
        receipt = {"contract": CONTRACT, "peer": peer, "observed_at_utc": datetime.now(timezone.utc).isoformat(),
                   "apply": args.apply, "route": connection.route, "state_root": str(args.state_root),
                   "members": len(merged), "skills": sorted({"/".join(k.split('/')[:2]) for k in merged}),
                   "changes": changes, "retirements": retired, "conflicts": conflicts,
                   "state": "conflict" if conflicts else "planned"}
        atomic_write_json(args.output / "receipt.json", receipt)
        if conflicts:
            print(json.dumps(receipt, ensure_ascii=False, indent=2))
            return 2
        validate_entrypoints(merged)
        if args.apply:
            if inventory(local_roots) != local or pending_retirements(pending, peer) != retired:
                raise SkillSyncError("local skills or retirements changed since planning")
            run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:8]
            remote_result = call("install", expected=remote, desired=merged, run_id=run_id,
                                 retirements=retired)
            receipt["remote_install"] = {k: v for k, v in remote_result.items() if k != "files"}
            atomic_write_json(args.output / "receipt.json", receipt | {"state": "remote_applied"})
            local_result = install(local_roots, local, merged, run_id)
            receipt["local_install"] = {k: v for k, v in local_result.items() if k != "files"}
            after_local, after_remote = inventory(local_roots), call("inventory")["files"]
            if after_local != merged or after_remote != merged or pending_retirements(pending, peer) != retired:
                raise SkillSyncError("post-install members or retirements differ; baseline not advanced")
            atomic_write_json(args.output / "after.json", {"local": after_local, "remote": after_remote})
            atomic_write_json(baseline, {"contract": CONTRACT, "peer": peer, "files": merged})
            if retired:
                completed = args.state_root / f"applied-retirements-{run_id}.json"
                pending.rename(completed)
                receipt["retirement_receipt"] = str(completed)
            receipt["state"] = "synchronized"
            receipt["baseline"] = str(baseline)
            atomic_write_json(args.output / "receipt.json", receipt)
        print(json.dumps(receipt, ensure_ascii=False, indent=2))
        return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (SkillSyncError, SnapshotError, OSError, ValueError, subprocess.TimeoutExpired) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
