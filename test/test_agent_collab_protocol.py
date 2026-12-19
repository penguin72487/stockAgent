"""Tests for tools/agent_collab_protocol.py."""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path

import pytest

from tools import agent_collab_protocol as acp


def _make_paths(tmp_path: Path, task_id: str = "demo-task") -> acp.CollabPaths:
    repo = tmp_path / "repo"
    state = tmp_path / "state"
    repo.mkdir()
    task_dir = state / "tasks" / task_id
    task_dir.mkdir(parents=True)
    (task_dir / "task.json").write_text(json.dumps({"task_id": task_id, "rev": 1}), encoding="utf-8")
    return acp.CollabPaths(repo_root=repo, state_root=state, task_id=task_id)


def test_lease_mutual_exclusion_and_stale_reap(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    task_sha = acp.resolve_task_sha256(paths)
    assert task_sha is not None

    # Antigravity acquires storage:e-history
    lease = acp.acquire_lease(
        paths,
        domain="storage:e-history",
        agent_id="antigravity-gemini",
        session_id="ag-1",
        intent="unblock review tick",
        ttl_seconds=600,
        require_task_sha=task_sha,
    )
    assert lease["domain"] == "storage:e-history"

    # GPT6.3 ASTRA cannot steal an active lease
    with pytest.raises(acp.CollabError) as exc_info:
        acp.acquire_lease(
            paths,
            domain="storage:e-history",
            agent_id="gpt-6.3-astra",
            session_id="astra-1",
            intent="competing edit",
            ttl_seconds=600,
        )
    assert exc_info.value.exit_code == 2

    # Same owner can renew idempotently
    renewed = acp.acquire_lease(
        paths,
        domain="storage:e-history",
        agent_id="antigravity-gemini",
        session_id="ag-1",
        intent="renewed",
        ttl_seconds=900,
    )
    assert renewed["ttl_seconds"] == 900

    # Dead PID lease is safely reaped by peer
    acp.acquire_lease(
        paths,
        domain="code:web-snapshot",
        agent_id="gpt-6.3-astra",
        session_id="astra-dead",
        intent="simulate crashed worker",
        ttl_seconds=600,
        pid=99999999,
        start_ticks=12345,
    )
    reaped = acp.acquire_lease(
        paths,
        domain="code:web-snapshot",
        agent_id="antigravity-gemini",
        session_id="ag-1",
        intent="take over after crash",
        ttl_seconds=600,
    )
    assert reaped["reaped_prior_lease"]["reap_reason"] == "process_dead"

    # Non-owner cannot release active lease
    with pytest.raises(acp.CollabError) as rel_err:
        acp.release_lease(paths, domain="storage:e-history", agent_id="gpt-6.3-astra", session_id="astra-1")
    assert rel_err.value.exit_code == 2

    # Owner releases cleanly
    rel = acp.release_lease(paths, domain="storage:e-history", agent_id="antigravity-gemini", session_id="ag-1")
    assert rel["released"] is True

    # TTL-only lease (pid=None) stays active across short-lived CLI calls until expiry/release
    ttl_lease = acp.acquire_lease(
        paths,
        domain="docs:handoff",
        agent_id="antigravity-gemini",
        session_id="ag-cli",
        intent="short-lived cli acquire",
        ttl_seconds=600,
    )
    assert ttl_lease["pid"] is None
    st, reason = acp.lease_state(ttl_lease)
    assert (st, reason) == ("active", "live")


def test_handoff_cas_hash_chain_and_cross_verify(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ev1 = paths.repo_root / "evidence_a.json"
    ev1.write_text('{"ok": true}\n', encoding="utf-8")
    task_sha = acp.resolve_task_sha256(paths)
    assert task_sha is not None

    invariants = {k: True for k in acp.REQUIRED_INVARIANTS}

    # CAS mismatch must fail
    with pytest.raises(acp.CollabError) as cas_err:
        acp.seal_handoff(
            paths,
            seq=144,
            agent_id="antigravity-gemini",
            model="Gemini 4 Neon",
            surface="antigravity",
            session_id="ag-144",
            domains_worked=["storage:e-history"],
            summary="fixed review guard",
            verified_facts={"batches": 94},
            evidence_paths=[str(ev1)],
            invariants_checked=invariants,
            open_blockers=[],
            next_for_peer={"recommended_peer": "gpt-6.3-astra", "domains_suggested": ["storage:d-reclaim"], "prompt_brief": "check D 769"},
            expected_task_sha256="0" * 64,
        )
    assert cas_err.value.exit_code == 3

    # Valid seal #144
    ptr144 = acp.seal_handoff(
        paths,
        seq=144,
        agent_id="antigravity-gemini",
        model="Gemini 4 Neon",
        surface="antigravity",
        session_id="ag-144",
        domains_worked=["storage:e-history"],
        summary="fixed review guard",
        verified_facts={"batches": 94},
        evidence_paths=[str(ev1)],
        invariants_checked=invariants,
        open_blockers=["FinMind #69 still verifying"],
        next_for_peer={
            "recommended_peer": "gpt-6.3-astra",
            "domains_suggested": ["storage:d-reclaim"],
            "prompt_brief": "proceed with D 769 after #69 releases",
        },
        expected_task_sha256=task_sha,
        supersedes_seq=143,
        supersedes_sha256="a" * 64,
    )
    h144 = Path(ptr144["handoff_file"])
    assert stat.S_IMODE(h144.stat().st_mode) == 0o400

    # Cross-model verification by GPT6.3 ASTRA passes
    ver = acp.verify_handoff(
        paths,
        seq=144,
        reviewer_agent_id="gpt-6.3-astra",
        reviewer_model="GPT-6.3 ASTRA",
        verdict="pass",
        checks_run=["pytest test/test_agent_collab_protocol.py"],
        findings=[],
    )
    assert ver["verdict"] == "pass"
    assert ver["reviewer"]["independent_peer"] is True
    assert ver["chain_ok"] is True

    # Peer prompt is compact and mentions handoff #144
    prompt = acp.render_peer_prompt(paths)
    assert "proceed with D 769" not in prompt and "FinMind #69" not in prompt
    assert "verify --dry-run" in prompt
    assert "Handoff #144" in prompt
    assert "antigravity-gemini" in prompt
    assert len(prompt.encode("utf-8")) < 2048
    sealed = Path(ptr144["handoff_file"])
    original = sealed.read_bytes()
    sealed.write_bytes(original + b" ")
    with pytest.raises(acp.CollabError, match="digest"):
        acp.render_peer_prompt(paths)
    sealed.write_bytes(original)

    # Seal #145 chains cleanly to #144
    ptr145 = acp.seal_handoff(
        paths,
        seq=145,
        agent_id="gpt-6.3-astra",
        model="GPT-6.3 ASTRA",
        surface="codex",
        session_id="astra-145",
        domains_worked=["storage:d-reclaim"],
        summary="rebound D 769",
        verified_facts={"d_remaining": 0},
        evidence_paths=[str(ev1)],
        invariants_checked=invariants,
        open_blockers=[],
        next_for_peer={"recommended_peer": "antigravity-gemini", "domains_suggested": [], "prompt_brief": "verify"},
        expected_task_sha256=task_sha,
    )
    doc145 = json.loads(Path(ptr145["handoff_file"]).read_text(encoding="utf-8"))
    assert doc145["supersedes_seq"] == 144
    assert doc145["supersedes_sha256"] == ptr144["handoff_sha256"]

    # Tampering with evidence file causes independent verification to fail
    ev1.write_text('{"ok": false}\n', encoding="utf-8")
    tampered = acp.verify_handoff(
        paths,
        seq=145,
        reviewer_agent_id="antigravity-gemini",
        reviewer_model="Gemini 4 Neon",
        verdict="pass",
        checks_run=["sha check"],
        findings=[],
        write_receipt=False,
    )
    assert tampered["verdict"] == "fail"
    assert any(m.startswith("sha_mismatch:") for m in tampered["evidence_mismatches"])


def test_cli_end_to_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    paths = _make_paths(tmp_path, task_id="cli-task")
    facts = tmp_path / "facts.json"
    facts.write_text('{"verified": 1}', encoding="utf-8")
    ev = paths.repo_root / "ev.txt"
    ev.write_text("proof\n", encoding="utf-8")

    base = ["--repo-root", str(paths.repo_root), "--state-root", str(paths.state_root)]
    assert acp.main(base + ["acquire", "--task-id", "cli-task", "--domain", "docs:handoff", "--agent-id", "antigravity", "--session-id", "s1", "--intent", "test"]) == 0
    assert acp.main(base + ["status", "--task-id", "cli-task"]) == 0
    out = json.loads(capsys.readouterr().out.strip().split("\n}\n")[-1])
    assert len(out["active_leases"]) == 1

    assert acp.main(
        base
        + [
            "seal",
            "--task-id",
            "cli-task",
            "--seq",
            "1",
            "--agent-id",
            "antigravity",
            "--model",
            "Gemini 4 Neon",
            "--surface",
            "antigravity",
            "--session-id",
            "s1",
            "--domain",
            "docs:handoff",
            "--summary",
            "initial seal",
            "--facts-json",
            str(facts),
            "--evidence",
            str(ev),
            "--peer",
            "gpt-6.3-astra",
            "--peer-brief",
            "verify initial seal",
            "--attest-invariants",
        ]
    ) == 0
    assert acp.main(base + ["render-prompt", "--task-id", "cli-task"]) == 0
    assert acp.main(base + ["release", "--task-id", "cli-task", "--domain", "docs:handoff", "--agent-id", "antigravity", "--session-id", "s1"]) == 0
