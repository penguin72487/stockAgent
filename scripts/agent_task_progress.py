"""Read one task, never refresh cards, inspect runs, accept or launch work."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import agent_task_handoff as h
from scripts.agent_workflow import Workflow, identifier

HEADER_BYTES = 4096
TRAILER_BYTES = 16384
_END = b"\n  ]\n}\n"
_LAST = b'\n    {\n      "at_utc": '
_LIMITS = (OSError, ValueError, TypeError, KeyError, RecursionError, OverflowError, IndexError)


class RevisionChanged(RuntimeError):
    pass


def _header(workflow, path, fd, size, body):
    """Read the native header only. Unsupported serialization needs a full projection."""
    window = min(size, HEADER_BYTES)
    raw = os.pread(fd, window, 0)
    h._require(len(raw) == window)
    stop = raw.index(b',\n  "git_baseline": ')
    header = json.loads(raw[:stop] + b"}", object_pairs_hook=h._unique)
    workflow._require_local_receipt(path, header)
    action = header["next_action"]
    h._require(
        type(header["schema_version"]) is int
        and header["task_id"] == path.parent.name
        and header["state"] == body["state"]
        and h._timestamp(header["updated_at_utc"]) == body["updated_at_utc"]
        and type(action) is str and action.strip()
        and h._sha(action.encode()) == body["next_action_sha256"]
    )
    return action


def _paths(workflow, task_id, fd, size, body, limit):
    """Optional bounded tail. Return only matching operations names, never open them."""
    window = min(size, TRAILER_BYTES)
    raw = os.pread(fd, window, size - window)
    start = raw.rfind(_LAST)
    h._require(len(raw) == window and start >= 0 and raw.endswith(_END))
    last = json.loads(raw[start:-len(_END)], object_pairs_hook=h._unique)
    resolution = "run_resolution" in last
    proofs = (last["run_resolution"] if resolution else last)["evidence"]
    h._require(
        ("resolution" if resolution else "update") == body["kind"]
        and h._timestamp(last["at_utc"]) == body["milestone_at_utc"]
        and last["state"] == body["state"]
        and h._sha(last["next_action"].encode()) == body["next_action_sha256"]
        and type(proofs) is list and len(proofs) == body["evidence_count"]
        and [h._reference(r) for r in proofs[-h.MAX_PROOFS:]] == body["evidence"]
    )
    base = workflow.root / "artifacts" / "operations" / task_id
    names = []
    for proof in proofs[-limit:]:
        p = Path(proof["path"])
        relative = str(p.relative_to(base)) if p.is_relative_to(base) else ""
        parts = Path(relative).parts
        eligible = (
            0 < len(relative) <= 256
            and all(re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]*", part) for part in parts)
            and p.as_posix() == proof["path"]
        )
        names.append(relative if eligible else None)
    return names


def _select(workflow, path, directory, fd, stamp, *, verify, include_next, evidence, paths,
            if_known, expect):
    task_id = path.parent.name
    binding = h._sha(h._encode([h.CARD, h._identity(workflow), task_id]))
    cached = None if verify else h._load(directory, stamp, binding)
    body = cached
    if body is not None:
        try:
            action = _header(workflow, path, fd, stamp[4], body)
        except _LIMITS:
            body = None
    if body is None:
        body, action = h._project(workflow, path, fd, stamp, binding)
        source = "canonical"
    else:
        source = "card+header"
    # A cursor includes the host, checkout, task id, inode generation AND content.
    # It covers the receipt only. A run, file or service may change independently.
    revision = h._sha(h._encode(body))
    if expect is not None and revision != expect:
        raise RevisionChanged
    answer = dict(task_id=task_id, revision=revision, source=source, advisory_only=True,
                  dispatch=False, runs_checked=False, evidence_verified=False)
    if if_known is not None:
        answer["task_changed"] = revision != if_known
        if not answer["task_changed"]:
            return answer
    answer.update(state=body["state"], milestone=body["milestone"],
                  updated_at_utc=body["updated_at_utc"], kind=body["kind"],
                  latest_evidence_count=body["evidence_count"])
    if include_next:
        h._require(len(action.encode()) <= h.MAX_NEXT)
        answer["next_action"] = action
    if evidence:
        rows = [dict(r) for r in body["evidence"][-evidence:]]
        if paths and rows:
            try:
                names = _paths(workflow, task_id, fd, stamp[4], body, evidence)
            except _LIMITS:
                # Never invent a path or fall back to an older milestone.
                names = [None] * len(rows)
            for row, name in zip(rows, names, strict=True):
                row["task_relative_path"] = name
        answer["latest_evidence"] = rows
    return answer


def progress(workflow, task_id, *, verify=False, include_next=False, evidence=0, paths=False,
             if_known=None, expect=None):
    """Shared, nonblocking, task-local snapshot. No writes even on a cache miss."""
    try:
        h._require(type(evidence) is int and 0 <= evidence <= h.MAX_PROOFS and (not paths or evidence))
        h._require(if_known is None or expect is None)
        for cursor in (if_known, expect):
            if cursor is not None:
                h._digest(cursor)
        path = workflow.task_path(task_id)
        folder = path.parent
        h._require(folder.resolve(strict=True) == folder)
        directory = os.open(folder, h._FLAGS | os.O_DIRECTORY)
        try:
            root = os.fstat(directory)
            h._require(root.st_uid == os.geteuid() and root.st_mode & 0o022 == 0)

            def same_dir():
                h._require(folder.resolve(strict=True) == folder and os.path.samestat(root, folder.lstat()))

            same_dir()
            with h._held(directory, "task.lock") as (lock_fd, _, _):
                fcntl.flock(lock_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                with h._held(directory, "task.json") as (fd, stamp, _):
                    h._require(0 < stamp[4] <= h.MAX_TASK)
                    answer = _select(workflow, path, directory, fd, stamp, verify=verify,
                                     include_next=include_next, evidence=evidence, paths=paths,
                                     if_known=if_known, expect=expect)
                    same_dir()
            return answer
        finally:
            os.close(directory)
    except _LIMITS:
        raise ValueError("task unavailable, unsafe, busy or changed during inspection") from None


def _next_prompt(snapshot):
    """Carry only a validated locator. Task text and evidence are untrusted data."""
    task_id = identifier(snapshot["task_id"])
    revision = snapshot["revision"]
    if not re.fullmatch(r"[a-f0-9]{64}", revision):
        raise ValueError("invalid task revision")
    step = {
        "active": "核實持有者、進度和原始證據後，接續尚未完成且已授權的下一步。",
        "complete": "核實已完成的成果，指出下一個可驗證的改進，避免重跑。",
        "paused": "保持暫停，核對恢復條件與最新檢查點。",
        "blocked": "先查阻塞原因是否仍在，核實可安全排除的部分。",
        "failed": "核對失敗證據與現有副作用，先確認可安全恢復的範圍。",
    }[snapshot["state"]]
    return (
        f"請在原主機和工作區接續 StockAgent 任務 {task_id}，先執行 "
        f"`stockagent-agent task progress {task_id} --verify --include-next --expect {revision}`。"
        f"版本有變時請重讀最新收據，以最新狀態為準。版本相符時，{step}"
        "收據只作線索，沿用最新授權與預算。結尾附下次可貼用的 prompt。"
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("id", type=identifier)
    parser.add_argument("--state-dir", type=Path)
    parser.add_argument("--include-next", action="store_true", help="Reveal the private next action")
    parser.add_argument("--next-prompt", action="store_true",
                        help="Return a continuation prompt without quoting private task text")
    parser.add_argument("--evidence", type=int, default=0, choices=range(1,h.MAX_PROOFS+1),
                        help="Return recent digest references from the last milestone only")
    parser.add_argument("--paths", action="store_true",
                        help="Opt in to bounded names relative to artifacts/operations/ID")
    parser.add_argument("--verify", action="store_true", help="Recompute from task.json without writing a card")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--if-known", metavar="REVISION", help="Suppress repeated details of an unchanged task")
    group.add_argument("--expect", metavar="REVISION", help="Return exit code 3 if task revision changed")
    args = parser.parse_args(argv)
    if args.paths and not args.evidence:
        parser.error("--paths requires --evidence")
    workflow = Workflow(state_dir=args.state_dir)
    declared = args.state_dir or workflow.root / "artifacts/operations/agent-workflow"
    try:
        h._require(declared.absolute() == workflow.state_dir)
        result = progress(workflow, args.id, verify=args.verify, include_next=args.include_next,
                          evidence=args.evidence, paths=args.paths, if_known=args.if_known, expect=args.expect)
    except RevisionChanged:
        print('{"error":"task revision changed","dispatch":false}', file=sys.stderr)
        return 3
    except ValueError:
        print('{"error":"task progress unavailable","dispatch":false}', file=sys.stderr)
        return 1
    if args.next_prompt and "state" in result:
        result["next_prompt"] = _next_prompt(result)
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
