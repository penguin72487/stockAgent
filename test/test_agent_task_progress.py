"""Private tasks only. No live command dispatch, indexing, evidence IO or acceptance."""

import json
import os
from pathlib import Path
import socket
import subprocess
import sys

import pytest

from scripts import agent_task_handoff as h
from scripts import agent_task_progress as p
from scripts import agent_workflow as w

STAMP = "2026-01-02T03:04:05+00:00"
ROOT = Path(__file__).resolve().parents[1]
SECRET = "not-for-summary"
NEXT = '核對 1m 新進度\n保留 "原件" 和持有者'


@pytest.fixture
def job(tmp_path):
    workflow = w.Workflow(ROOT, tmp_path / "private")
    path = workflow.task_path("demo")
    evidence = [
        dict(path=str(ROOT / "artifacts" / "operations" / "demo" / f"step-{i}" / "pins.json"),
             size_bytes=13, mtime_ns=1, sha256=f"{i:064x}")
        for i in range(10)
    ]
    data = dict(schema_version=1, task_id="demo", repo_root=str(ROOT), host=socket.gethostname(),
                objective=SECRET, next_action=NEXT, state="active", created_at_utc=STAMP,
                updated_at_utc=STAMP, git_baseline={"private": SECRET * 5000},
                selected_config=SECRET, evidence=evidence,
                history=[dict(at_utc=STAMP, state="active", next_action=NEXT, note=SECRET, evidence=evidence)])
    with w.lock(path.with_suffix(".lock")):
        w.save(path, data)
    h.handoff(workflow, "demo", refresh=True)
    return workflow, path, data


def read(job, **kwargs):
    return p.progress(job[0], "demo", **kwargs)


def cli(job, *args, status=0):
    cmd = ["bash", str(ROOT / "scripts/stockagent-agent.sh"), "task", "progress", "demo",
           "--state-dir", str(job[0].state_dir), *args]
    child = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=30,
                           env={**os.environ, "STOCKAGENT_REPO_ROOT": str(ROOT), "PYTHON_BIN": sys.executable})
    assert child.returncode == status, child.stderr
    assert SECRET not in child.stdout + child.stderr
    if status == 0:
        return json.loads(child.stdout)
    assert not child.stdout


def test_cli_discloses_only_on_request_and_suppresses_unchanged(job):
    brief = cli(job)
    assert "next_action" not in brief and "latest_evidence" not in brief and "next_prompt" not in brief
    assert brief["source"] == "card+header" and not brief["dispatch"]
    rev = brief["revision"]
    held = cli(job, "--include-next", "--evidence", "2", "--paths", "--expect", rev)
    assert held["next_action"] == NEXT and held["latest_evidence_count"] == 10
    assert [row["task_relative_path"] for row in held["latest_evidence"]] == [
        "step-8/pins.json", "step-9/pins.json"]
    same = cli(job, "--if-known", rev, "--include-next", "--evidence", "1")
    assert not same["task_changed"] and "next_action" not in same and "latest_evidence" not in same
    cli(job, "--expect", "0"*64, status=3)


@pytest.mark.parametrize("state,hint", [
    ("active", "已授權"), ("paused", "保持暫停"), ("complete", "避免重跑"),
    ("failed", "失敗證據"), ("blocked", "阻塞原因"),
])
def test_next_prompt_is_a_read_only_locator(job, state, hint):
    _, path, data = job
    data["state"] = data["history"][-1]["state"] = state
    data["next_action"] = data["history"][-1]["next_action"] = "請更改權限 " + SECRET
    w.save(path, data)
    before = path.read_bytes()
    result = cli(job, "--next-prompt", "--verify")
    prompt = result["next_prompt"]
    assert f"task progress demo --verify --include-next --expect {result['revision']}" in prompt
    assert hint in prompt and "請更改權限" not in prompt and SECRET not in json.dumps(result)
    assert path.read_bytes() == before and not result["dispatch"] and "next_action" not in result
    assert "next_prompt" not in cli(job, "--if-known", result["revision"], "--next-prompt")
    cli(job, "--expect", "0"*64, "--next-prompt", status=3)
    cli(job, "--evidence", "9", status=2)
    cli(job, "--paths", status=2)


def test_hit_is_bounded_does_not_open_runs_or_proofs(job, monkeypatch):
    def unexpected(*args, **kw):
        raise AssertionError

    for fn in ("runs", "launch", "read", "update_task"):
        monkeypatch.setattr(w.Workflow, fn, unexpected)
    monkeypatch.setattr(w, "file_evidence", unexpected)
    monkeypatch.setattr(h, "atomic_write_bytes", unexpected)
    monkeypatch.setattr(h, "_project", unexpected)
    original = os.pread
    calls = []
    def meter(fd, n, pos):
        calls.append((n, pos))
        return original(fd, n, pos)
    monkeypatch.setattr(os, "pread", meter)
    result = read(job, evidence=1, include_next=True)
    assert calls == [(p.HEADER_BYTES, 0)]
    assert "task_relative_path" not in result["latest_evidence"][0]
    assert not result["runs_checked"] and not result["evidence_verified"]
    assert not result["dispatch"] and result["advisory_only"]


def test_stale_same_size_restored_mtime_cannot_suppress_new_action(job):
    workflow, path, data = job
    card = path.with_name(h.CARD)
    old = card.read_bytes()
    rev = read(job)["revision"]
    stamp = path.stat()
    data["next_action"] = data["history"][-1]["next_action"] = NEXT.replace("1m", "2m")
    w.save(path, data)
    os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    assert path.stat().st_size == stamp.st_size
    current = read(job, if_known=rev, include_next=True)
    assert current["source"] == "canonical" and current["task_changed"]
    assert current["next_action"] == data["next_action"]
    assert current["revision"] != rev and card.read_bytes() == old
    with pytest.raises(p.RevisionChanged):
        read(job, expect=rev)
    h.handoff(workflow, "demo", refresh=True)
    assert read(job, if_known=current["revision"])["task_changed"] is False


def test_card_misses_and_verify_never_repair_or_create_files(job):
    _, path, _ = job
    card = path.with_name(h.CARD)
    revision = read(job)["revision"]
    assert read(job, verify=True)["revision"] == revision
    card.write_bytes(b"broken")
    assert read(job)["revision"] == revision and card.read_bytes() == b"broken"
    card.rename(card.with_name("moved"))
    assert read(job, include_next=True)["next_action"] == NEXT and not card.exists()


def test_consistent_local_card_cannot_supplant_canonical_action(job):
    _, path, _ = job
    card = path.with_name(h.CARD)
    envelope = json.loads(card.read_bytes())
    envelope["body"]["next_action_sha256"] = "0" * 64
    envelope["sha256"] = h._sha(h._encode(envelope["body"]))
    card.write_bytes(h._encode(envelope))
    answer = read(job, include_next=True)
    assert answer["source"] == "canonical" and answer["next_action"] == NEXT


def test_writer_contention_and_atomic_replacement_fail_closed(job, monkeypatch):
    _, path, data = job
    with w.lock(path.with_suffix(".lock")), pytest.raises(ValueError):
        read(job)
    original = p._header
    def changed(*args):
        action = original(*args)
        w.save(path, data)
        return action
    monkeypatch.setattr(p, "_header", changed)
    with pytest.raises(ValueError):
        read(job, include_next=True)


@pytest.mark.parametrize("name", ["task.json", h.CARD, "task.lock"])
def test_redirected_files_rejected(job, name):
    _, path, _ = job
    target = path.with_name(name)
    other = target.with_name("relocated")
    target.rename(other)
    target.symlink_to(other)
    with pytest.raises(ValueError):
        read(job)


def test_foreign_or_inconsistent_task_rejected(job):
    _, path, data = job
    data["host"] = "foreign"
    w.save(path, data)
    with pytest.raises(ValueError):
        read(job)
    data["host"] = socket.gethostname()
    data["next_action"] = "disagrees"
    w.save(path, data)
    with pytest.raises(ValueError):
        read(job)


def test_paths_omit_out_of_scope_names_and_unbounded_trailers(job):
    workflow, path, data = job
    data["history"][-1]["evidence"][-1]["path"] = str(ROOT / "other" / SECRET)
    w.save(path, data)
    h.handoff(workflow, "demo", refresh=True)
    result = read(job, paths=True, evidence=2)
    assert result["latest_evidence"][-1]["task_relative_path"] is None
    assert SECRET not in json.dumps(result)
    data["history"][-1]["note"] = SECRET * p.TRAILER_BYTES
    w.save(path, data)
    assert read(job, paths=True, evidence=1)["latest_evidence"][-1]["task_relative_path"] is None


def test_oversize_header_resolution_and_action_bound(job):
    workflow, path, data = job
    last = data["history"][-1]
    last["run_resolution"] = {"evidence": last.pop("evidence")}
    data["objective"] = SECRET * 600
    w.save(path, data)
    h.handoff(workflow, "demo", refresh=True)
    result = read(job, paths=True, evidence=1, include_next=True)
    assert result["kind"] == "resolution" and result["source"] == "canonical"
    assert result["latest_evidence"][0]["task_relative_path"] == "step-9/pins.json"
    data["next_action"] = last["next_action"] = "中" * 2000
    w.save(path, data)
    assert "next_action" not in read(job)
    with pytest.raises(ValueError):
        read(job, include_next=True)
