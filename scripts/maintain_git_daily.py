#!/usr/bin/env python3
"""Organize StockAgent changes into tested commits and fast-forward twRule."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

if __package__:
    from . import audit_git_content as content
    from .git_daily_checks import verify_candidate
else:
    import audit_git_content as content
    from git_daily_checks import verify_candidate


REF = "refs/heads/twRule"
TRACKING_REF = "refs/remotes/origin/twRule"
GITHUB_URL = "https://github.com/penguin72487/stockAgent.git"
GIT_OPERATION_MARKERS = ("MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-apply",
                         "rebase-merge", "sequencer", "index.lock", "BISECT_START")


class Deferred(RuntimeError):
    """A run that needs a fresh checkout, review, or remote read before publication."""


def command(repo: Path, *args: str, env: dict | None = None, data: bytes | None = None,
            check: bool = True) -> subprocess.CompletedProcess:
    environment = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0",
                   "GIT_NO_REPLACE_OBJECTS": "1"}
    if env:
        environment.update(env)
    return subprocess.run(args, cwd=repo, env=environment, input=data, capture_output=True,
                          timeout=180, check=check)


def git(repo: Path, *args: str, **kwargs) -> bytes:
    return command(repo, "git", "--literal-pathspecs", *args, **kwargs).stdout


def paths(output: bytes) -> set[str]:
    return {os.fsdecode(value) for value in output.split(b"\0") if value}


def check_checkout(repo: Path) -> str:
    branch = command(repo, "git", "symbolic-ref", "-q", "HEAD", check=False)
    if branch.returncode or branch.stdout.decode().strip() != REF:
        raise Deferred("wrong_branch")
    git_dir = Path(git(repo, "rev-parse", "--absolute-git-dir").decode().strip())
    if any((git_dir / path).exists() for path in GIT_OPERATION_MARKERS) or git(repo, "ls-files", "-u"):
        raise Deferred("git_operation_in_progress")
    return git(repo, "rev-parse", REF).decode().strip()


def verify_origin(repo: Path, target: str) -> None:
    for args in [("--all",), ("--all", "--push")]:
        urls = git(repo, "remote", "get-url", *args, "origin").decode().splitlines()
        if urls != [target]:
            raise Deferred("origin_url_changed")


def transport(repo: Path, target: str, *args: str) -> bytes:
    settings = ()
    if target == GITHUB_URL:
        settings = ("-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential")
    return git(repo, *settings, *args)


def remote_head(repo: Path, target: str) -> str:
    rows = transport(repo, target, "ls-remote", "--refs", target, REF).decode().splitlines()
    if len(rows) != 1:
        raise Deferred("remote_branch_not_found")
    oid, name = rows[0].split("\t", 1)
    if name != REF or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", oid):
        raise Deferred("remote_branch_unverified")
    return oid


def initial_read_hint(stderr: bytes | None) -> str:
    """Return only fixed diagnostic labels. Never log Git's private output."""
    if not isinstance(stderr, bytes):
        return "unclassified"
    tail = stderr[-8192:].lower()
    for label, fragments in (
        ("proxy", (b"could not resolve proxy", b"proxy connect aborted", b"proxy authentication required")),
        ("dns", (b"could not resolve host", b"temporary failure in name resolution")),
        ("tls", (b"ssl certificate", b"certificate verify failed", b"tls handshake", b"gnutls_handshake")),
        ("credential_unavailable", (b"gh: not found", b"gh: command not found", b"could not read username")),
        ("authentication", (b"authentication failed", b"invalid username or token", b"returned error: 401")),
        ("rate_limit", (b"returned error: 429", b"rate limit exceeded")),
        ("repository_or_access", (b"repository not found", b"returned error: 403", b"returned error: 404")),
        ("upstream_http", (b"returned error: 5",)),
        ("timeout", (b"timed out", b"timeout was reached")),
        ("connection", (b"failed to connect", b"connection reset", b"network is unreachable")),
    ):
        if any(fragment in tail for fragment in fragments):
            return label
    return "unclassified"


def refresh_tracking(repo: Path, target: str, observed: str) -> None:
    current = command(repo, "git", "rev-parse", "--verify", "-q", TRACKING_REF, check=False)
    if current.stdout.decode().strip() == observed:
        return
    # Explicit URL pins the destination and this fetch refreshes the normal
    # tracking ref without updating the checkout or fetching other branches.
    verify_origin(repo, target)
    transport(repo, target, "fetch", "--no-tags", "--no-recurse-submodules", "--no-write-fetch-head",
              "--no-auto-maintenance", target, f"{REF}:{TRACKING_REF}")


def check_secrets(repo: Path, base: str, head: str) -> None:
    # Use the Git directory as the source so an uncommitted worktree config
    # cannot change the scanner's default rules or ignore findings.
    git_dir = git(repo, "rev-parse", "--absolute-git-dir").decode().strip()
    log_opts = f"--full-history -m --no-ext-diff --no-textconv --no-renames {base}..{head}"
    scanner = command(repo, "env", "-u", "GITLEAKS_CONFIG", "gitleaks", "detect",
                      "--source", git_dir, "--log-opts", log_opts,
                      "--redact", "--no-banner", "--exit-code", "3", check=False)
    if scanner.returncode == 3:
        raise Deferred("secret_scan_findings")
    scanner.check_returncode()


SUBJECTS = {
    "git": "Maintain repository hygiene and verified daily publication",
    "runtime": "Update runtime, dependencies and engineering tools",
    "storage": "Update storage, archive and recovery workflows",
    "acquisition": "Update provider acquisition and source contracts",
    "research": "Update research data, accounting and training",
    "live": "Update live signal, paper execution and recovery services",
    "web": "Update dashboards and browser contracts",
    "deployment": "Update deployment templates and scheduled services",
    "tests": "Extend regression coverage and test fixtures",
    "docs": "Record operating contracts and research findings",
}


def topic(path: str) -> str:
    name = Path(path).name.removeprefix("test_")
    if path in {".gitignore", "docs/agents/git.md"} or name.startswith(
            ("audit_git_content", "maintain_git_daily", "git_daily_", "stockagent-daily-git.")):
        return "git"
    if path.startswith(("docs/", ".agents/")) or path == "README.md":
        return "docs"
    if path.startswith("deploy/"):
        return "deployment"
    if path.startswith("downloader/"):
        return "acquisition"
    if path.startswith("services/discord_bot/"):
        return "live"
    if path.startswith("services/") or "dashboard" in name or name.endswith((".mjs", ".cjs")):
        return "web"
    if path.startswith(("stockagent/data_sync/", "configs/data_sync/")) or any(
            part in name for part in ("archive", "migration", "storage", "backup", "packed_", "repack", "workspace")):
        return "storage"
    if path.startswith("stockagent/live/") or name.startswith(
            ("tw_day_trade", "paper_", "signal_", "live_", "discord_", "opening_", "score_")):
        return "live"
    if any(part in name for part in ("finmind", "finlab", "openbb", "tej_", "shioaji", "download", "tw_public")):
        return "acquisition"
    if path.startswith(("stockagent/data/", "stockagent/backtest/", "stockagent/training/",
                        "stockagent/models/", "configs/tw_", "configs/calendars/")) or any(
            part in name for part in ("train", "futures", "option_", "backtest", "loss", "research", "explain")):
        return "research"
    return "tests" if path.startswith("test/") else "runtime"


def propose(repo: Path, head: str, audit: dict, result: dict) -> tuple[dict, set[str], list[str], dict]:
    """Keep uncertain paths visible for review. Never infer a deletion from an absent source."""
    tracked = {row["path"]: row for row in audit["tracked"]}
    changed = paths(git(repo, "diff", "--no-renames", "--name-only", "-z", head))
    candidates = changed | {row["path"] for row in audit["untracked"]}
    candidates.update(result["tracked_exclusions"])
    groups = {key: [] for key in SUBJECTS}
    ignored, cleanup, review, approved = [], set(), [], {}
    locally_ignored = paths(git(repo, "ls-files", "-ci", "-z", "--exclude-standard"))
    for path in sorted(candidates):
        file = repo / path
        if not path.isprintable() or "\\" in path or path != path.strip():
            review.append({"path": path, "reason": "unusual path"})
            continue
        if file.is_symlink() or not file.is_file() or file.resolve() != file:
            review.append({"path": path, "reason": "missing, redirected or non-regular file"})
            continue
        info = file.stat()
        role = content.daily_decision(path, info.st_size, tracked=path in tracked)
        if role["decision"] == "exclude":
            if path in tracked:
                cleanup.add(path)
            ignored.append(path)
        elif role["decision"] == "review":
            review.append({"path": path, "reason": role["reason"]})
        elif path in locally_ignored:
            review.append({"path": path, "reason": "tracked source matches local ignore rules"})
        else:
            try:
                body = file.read_bytes()
                if b"\0" in body:
                    raise ValueError("binary")
                body.decode("utf-8")
            except ValueError:
                review.append({"path": path, "reason": "binary or non-UTF-8 input"})
                continue
            if len(body) != info.st_size:
                raise Deferred("source_changed_during_review")
            # Compare the reviewed Git blob identity with the eventual staged
            # object, including changes during the scan and Git clean filters.
            digest = hashlib.sha1() if len(head) == 40 else hashlib.sha256()
            digest.update(f"blob {len(body)}\0".encode())
            digest.update(body)
            approved[path] = (digest.hexdigest(), "100755" if info.st_mode & 0o100 else "100644")
            groups[topic(path)].append(path)

    # check-ignore reads local/global rules too. An already tracked output
    # needs a committed rule, so confirm matches against the root file alone.
    existing = paths(git(repo, "ls-files", "-ci", "-z", "--exclude-from=.gitignore"))
    additions = sorted(set(ignored) - existing)
    if additions and ".gitignore" not in groups["git"]:
        groups["git"].append(".gitignore")
    result.update(cleanup_paths=sorted(cleanup), ignore_additions=additions, review=review,
                  groups={key: members for key, members in groups.items() if members})
    return result["groups"], cleanup, additions, approved


def ignore_suffix(original: bytes, additions: list[str]) -> bytes:
    """Append literal, root-anchored file rules. Keep wildcards in names literal."""
    if not additions:
        return b""
    lines = ["/" + re.sub(r"([*?\[\]])", r"\\\1", name) for name in additions]
    separator = "" if not original or original.endswith(b"\n") else "\n"
    return (separator + "\n".join(lines) + "\n").encode()


def commit_groups(repo: Path, head: str, work: Path, groups: dict, cleanup: set[str],
                  original: bytes, suffix: bytes, approved: dict, result: dict) -> str:
    """Build unreachable commits with an independent index until the checks pass."""
    env = {"GIT_INDEX_FILE": str(work / "candidate-index")}
    git(repo, "read-tree", head, env=env)
    tip = head
    result["commits"] = []
    for key in SUBJECTS:
        members = groups.get(key, [])
        if not members and not (key == "git" and cleanup):
            continue
        if key == "git" and cleanup:
            remove_tracking(repo, cleanup, env=env)
        if members:
            data = b"".join(os.fsencode(name) + b"\0" for name in members)
            git(repo, "add", "--pathspec-from-file=-", "--pathspec-file-nul", data=data, env=env)
        if key == "git" and suffix:
            oid = git(repo, "hash-object", "-w", "--stdin", data=original + suffix).decode().strip()
            git(repo, "update-index", "--add", "--cacheinfo", f"100644,{oid},.gitignore", env=env)
            approved[".gitignore"] = (oid, "100644")
        staged = {}
        for entry in git(repo, "ls-files", "--stage", "-z", env=env).split(b"\0"):
            if entry:
                meta, name = entry.split(b"\t", 1)
                mode, oid, _ = meta.decode().split()
                staged[os.fsdecode(name)] = (oid, mode)
        if any(staged.get(name) != approved[name] for name in members):
            raise Deferred("source_changed_during_snapshot")
        actual = paths(git(repo, "diff", "--cached", "--name-only", "-z", "--no-renames", tip, env=env))
        expected = set(members) | (cleanup if key == "git" else set())
        if actual != expected:
            raise Deferred("source_changed_during_snapshot")
        command(repo, sys.executable, str(Path(content.__file__).resolve()), "--repo", str(repo),
                "--staged", "--check", env=env)
        if command(repo, "git", "diff", "--cached", "--check", tip, env=env, check=False).returncode:
            result["check_group"] = key
            raise Deferred("git_diff_check_failed")
        tree = git(repo, "write-tree", env=env).decode().strip()
        unit = "file" if len(actual) == 1 else "files"
        message = f"{SUBJECTS[key]} ({len(actual)} {unit})"
        tip = git(repo, "commit-tree", tree, "-p", tip, "-m", message).decode().strip()
        result["commits"].append({"group": key, "sha": tip, "count": len(actual)})
    return tip


def is_cleanup_stage(repo: Path, head: str, cleanup: set[str]) -> bool:
    staged = paths(git(repo, "diff", "--cached", "--name-only", "-z", "--no-renames", head))
    deletions = paths(git(repo, "diff", "--cached", "--name-only", "-z", "--no-renames",
                          "--diff-filter=D", head))
    return staged == deletions and staged <= cleanup


def remove_tracking(repo: Path, cleanup: set[str], **kwargs) -> None:
    encoded = b"\0".join(os.fsencode(path) for path in sorted(cleanup)) + b"\0"
    git(repo, "rm", "--cached", "--ignore-unmatch", "--pathspec-from-file=-",
        "--pathspec-file-nul", data=encoded, **kwargs)


def advance(repo: Path, head: str, candidate: str, cleanup: set[str],
            original: bytes, suffix: bytes) -> None:
    # Compare-and-swap the branch while Git merges the index only. Any edits
    # made during verification stay in the worktree for the following run.
    with subprocess.Popen(["git", "update-ref", "-m", "daily Git hygiene", "--stdin"],
                          cwd=repo, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True) as transaction:
        try:
            transaction.stdin.write(f"start\nupdate {REF} {candidate} {head}\nprepare\n")
            transaction.stdin.flush()
            if (transaction.stdout.readline() != "start: ok\n"
                    or transaction.stdout.readline() != "prepare: ok\n"):
                raise Deferred("local_ref_changed")
            if check_checkout(repo) != head or not is_cleanup_stage(repo, head, cleanup):
                raise Deferred("local_index_or_head_changed")
            if suffix:
                ignore = repo / ".gitignore"
                if ignore.is_symlink() or ignore.read_bytes() != original:
                    raise Deferred("ignore_changed_during_tests")
                with ignore.open("ab") as stream:
                    stream.write(suffix)
            git(repo, "read-tree", "-i", "-m", head, candidate)
            transaction.stdin.write("commit\n")
            transaction.stdin.flush()
            if transaction.stdout.readline() != "commit: ok\n":
                raise Deferred("cleanup_ref_update_incomplete")
        finally:
            transaction.stdin.close()
    if transaction.returncode != 0:
        raise Deferred("cleanup_ref_update_incomplete")


def cleanup_commit(repo: Path, head: str, work: Path, result: dict, *, apply: bool) -> str:
    # Read ignore rules and tracked entries from the committed snapshot. Local
    # editor changes and personal .git/info/exclude rules cannot select removal.
    ignore = work / "committed-ignore"
    ignore.write_bytes(git(repo, "show", f"{head}:.gitignore"))
    env = {"GIT_INDEX_FILE": str(work / "index")}
    git(repo, "read-tree", head, env=env)
    ignored = paths(git(repo, "ls-files", "-ci", "-z", f"--exclude-from={ignore}", env=env))
    cleanup = {path for path in ignored if content.decision(path)["decision"] == "exclude"}
    result["cleanup_paths"] = sorted(cleanup)
    if not cleanup:
        return head
    if not is_cleanup_stage(repo, head, cleanup):
        result["cleanup_deferred"] = "unrelated_staged_changes"
        return head
    if not apply:
        return head

    remove_tracking(repo, cleanup, env=env)
    command(repo, sys.executable, str(Path(content.__file__).resolve()), "--repo", str(repo),
            "--staged", "--check", env=env)
    git(repo, "diff", "--cached", "--check", head, env=env)
    candidate_tree = git(repo, "write-tree", env=env).decode().strip()
    candidate = git(repo, "commit-tree", candidate_tree, "-p", head,
                    "-m", "Stop tracking ignored local runtime and data outputs").decode().strip()
    result["cleanup_commit"] = candidate
    return candidate


def maintain(repo: Path, target: str, work: Path, result: dict, *, apply: bool,
             organize: bool = False) -> None:
    head = check_checkout(repo)
    verify_origin(repo, target)
    audit = content.audit(repo)
    if audit["head"] != head:
        raise Deferred("local_ref_changed")
    result.update(local_before=head, indexed_paths=len(audit["tracked"]),
                  working_tree_changed=len(paths(git(repo, "diff", "--name-only", "-z", head))),
                  visible_untracked=len(audit["untracked"]),
                  untracked_exclusions_or_review=[row for row in audit["untracked"]
                                                   if row["decision"] != "keep"],
                  tracked_exclusions=[row["path"] for row in audit["tracked"]
                                      if row["decision"] == "exclude"])
    try:
        upstream = remote_head(repo, target)
    except subprocess.CalledProcessError as exc:
        result.update(failed_operation="initial_ls_remote", diagnostic_hint=initial_read_hint(exc.stderr))
        raise
    result["remote_before"] = upstream
    ancestor = command(repo, "git", "merge-base", "--is-ancestor", upstream, head, check=False)
    if ancestor.returncode:
        raise Deferred("remote_not_local_ancestor")

    original, suffix = b"", b""
    if organize:
        if not is_cleanup_stage(repo, head, set()):
            raise Deferred("user_staging_in_progress")
        if not (repo / ".gitignore").is_file() or (repo / ".gitignore").is_symlink():
            raise Deferred("missing_or_linked_ignore")
        original = (repo / ".gitignore").read_bytes()
        groups, cleanup, additions, approved = propose(repo, head, audit, result)
        if any(item["path"] == ".gitignore" for item in result["review"]):
            raise Deferred("ignore_requires_review")
        suffix = ignore_suffix(original, additions)
        candidate = head
        if apply:
            candidate = commit_groups(repo, head, work, groups, cleanup, original, suffix, approved, result)
    else:
        candidate = cleanup_commit(repo, head, work, result, apply=apply)
        cleanup = set(result["cleanup_paths"])
    result["candidate"] = candidate
    if candidate != upstream:
        result["outgoing_exclusions_or_review"] = content.outgoing_exclusions(repo, upstream, candidate)
        if result["outgoing_exclusions_or_review"]:
            raise Deferred("outgoing_paths_need_review")
        check_secrets(repo, upstream, candidate)
        result["secret_scan_passed"] = True
    if not apply:
        result["state"] = "planned"
        return
    if candidate == upstream:
        result.update(state="review_pending" if result.get("review") else "up_to_date",
                      local_after=head, remote_after=upstream)
        refresh_tracking(repo, target, upstream)
        return
    if organize or target == GITHUB_URL:
        checkout = work / "verified"
        git(work, "init", "--quiet", "--initial-branch=verification", str(checkout))
        git(checkout, "fetch", "--quiet", "--no-tags", "--no-recurse-submodules",
            str(repo), f"{candidate}:refs/heads/candidate")
        git(checkout, "checkout", "--quiet", "--detach", candidate)
        changed = paths(git(repo, "diff", "--name-only", "-z", "--no-renames", upstream, candidate))
        report_dir = work.parent / work.name.replace("run-", "checks-", 1)
        report_dir.mkdir(mode=0o700)
        result["checks"] = {}
        if not verify_candidate(checkout, changed, {topic(name) for name in changed},
                                report_dir, result["checks"]):
            raise Deferred("candidate_tests_failed")
        result["tested_sha"] = candidate
    verify_origin(repo, target)
    if check_checkout(repo) != head or remote_head(repo, target) != upstream:
        raise Deferred("ref_changed_before_push")
    if candidate != head:
        advance(repo, head, candidate, cleanup, original, suffix)
    if check_checkout(repo) != candidate:
        raise Deferred("local_ref_changed")
    result["local_after"] = candidate
    transport(repo, target, "push", "--porcelain", "--no-follow-tags", "--no-recurse-submodules",
              target, f"{candidate}:{REF}")
    result["push_accepted"] = True
    observed = remote_head(repo, target)
    result["remote_after"] = observed
    if observed != candidate:
        raise Deferred("push_readback_changed")
    result["state"] = "pushed"
    refresh_tracking(repo, target, observed)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path.cwd())
    parser.add_argument("--expected-url", default=GITHUB_URL)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="Commit eligible cleanup and push")
    parser.add_argument("--organize", action="store_true",
                        help="Classify local edits and test the exact candidate before pushing")
    args = parser.parse_args()
    os.umask(0o077)
    os.environ["GIT_OPTIONAL_LOCKS"] = "0"
    os.environ["GIT_NO_REPLACE_OBJECTS"] = "1"
    repo = args.repo.resolve(strict=True)
    state = args.state_dir.resolve()
    if Path(git(repo, "rev-parse", "--show-toplevel").decode().strip()) != repo or state.is_relative_to(repo):
        parser.error("specify the checkout root and a state directory outside it")
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (state / "owner.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(json.dumps({"state": "deferred", "reason": "run_already_active"}))
            return 75
        result = {"contract": "stockagent_daily_git_v2", "started_at": datetime.now(timezone.utc).isoformat(),
                  "branch": REF, "apply": args.apply, "organize": args.organize}
        exit_code = 0
        with TemporaryDirectory(prefix="run-", dir=state) as temp:
            work = Path(temp)
            try:
                maintain(repo, args.expected_url, work, result, apply=args.apply, organize=args.organize)
            except Deferred as exc:
                result.update(state="deferred", reason=str(exc))
                exit_code = 75
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                # Git and scanner diagnostics can contain private inputs.
                result.update(state="failed", reason=type(exc).__name__)
                if isinstance(exc, subprocess.CalledProcessError):
                    result["exit_code"] = exc.returncode
                    result["program"] = Path(exc.cmd[0]).name
                exit_code = 1
            result["finished_at"] = datetime.now(timezone.utc).isoformat()
            temporary = work / "receipt.json"
            temporary.write_text(json.dumps(result, ensure_ascii=True, indent=2) + "\n")
            if args.apply:
                history = state / "history"
                history.mkdir(exist_ok=True, mode=0o700)
                os.link(temporary, history / f"{result['started_at']}.json")
            os.replace(temporary, state / "latest.json")
        print(json.dumps({key: result[key] for key in ("state", "reason", "local_after", "remote_after")
                          if key in result}))
        return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
