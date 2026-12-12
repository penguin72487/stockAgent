import argparse
from datetime import datetime, timezone
import json
import subprocess
import sys

import pytest

from scripts import inventory_prompt_history, sync_codex_skills
from stockagent import prompt_history, prompt_peer, skill_sync


def _args(*options):
    parser = argparse.ArgumentParser()
    prompt_peer.add_peer_arguments(parser)
    return parser.parse_args(options)


@pytest.fixture
def training_node(tmp_path):
    monitor = tmp_path / "monitor"
    monitor.mkdir()
    observed = datetime.now(timezone.utc).isoformat()
    (monitor / "status.json").write_text(json.dumps({
        "contract": "stockagent_training_monitor_v1", "source_state": "ok",
        "observed_at": observed,
        "view": {"remote_node": "vast-42"},
    }))
    (monitor / "live.json").write_text(json.dumps({
        "contract": "stockagent_live_training_v1",
        "nodes": [{"node": "penguin"}, {"node": "vast-42", "source_state": "ok",
                                       "observed_at": observed, "jobs": []}],
    }))
    instance = tmp_path / "training-observer-vast42"
    instance.mkdir()
    for name in ("ssh.conf", "identity", "known_hosts"):
        (instance / name).touch(mode=0o600)
    (instance / "queue-observer.env").write_text(
        "STOCKAGENT_TRAINING_MONITOR_SSH_TARGET=root@train.example\n"
        "STOCKAGENT_TRAINING_MONITOR_SSH_PORT=2222\n"
        f"STOCKAGENT_TRAINING_MONITOR_SSH_IDENTITY={instance / 'identity'}\n"
        "STOCKAGENT_TRAINING_OBSERVER_INSTANCE_ID=42\n"
        f"STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG={instance / 'ssh.conf'}\n"
        "STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG_TARGET=root@train.example\n")
    (instance / "transport.env").write_text(
        "STOCKAGENT_TRAINING_OBSERVER_RELAY=relay.example\n"
        "STOCKAGENT_TRAINING_OBSERVER_RELAY_PORT=3333\n")
    for file in instance.glob("*.env"):
        file.chmod(0o600)
    return {"monitor": monitor, "enrollment": tmp_path}


@pytest.mark.parametrize("relay", [False, True])
def test_current_instance_guard_and_pinned_route(monkeypatch, training_node, relay):
    attempts = []

    def probe(args, **kwargs):
        attempts.append(args)
        if relay and len(attempts) == 1:
            return subprocess.CompletedProcess(args, 255, "")
        return subprocess.CompletedProcess(args, 0, "welcome\n42\n")

    monkeypatch.setattr(subprocess, "run", probe)
    peer = prompt_peer.resolve_peer(_args(), **training_node)
    assert peer.identity() == {"target": "root@train.example", "port": 2222, "instance_id": "42"}
    assert peer.route == ("relay" if relay else "direct")
    assert len(attempts) == (2 if relay else 1)
    for command in [*attempts, peer.command("run-sync")]:
        assert "HostKeyAlias=[train.example]:2222" in command
        assert "StrictHostKeyChecking=yes" in command
        assert "ControlPath=none" in command
        assert 'test "${CONTAINER_ID:-}" = 42 || exit 21' in command[-1]
    if relay:
        assert "HostName=relay.example" in peer.options
        assert peer.options[peer.options.index("-p") + 1] == "3333"


def test_changed_instance_or_live_inventory_blocks_before_ssh(monkeypatch, training_node):
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: pytest.fail("unexpected SSH call"))
    with pytest.raises(ValueError, match="changed"):
        prompt_peer.resolve_peer(_args("--expect-instance", "41"), **training_node)
    live = training_node["monitor"] / "live.json"
    live.write_text(live.read_text().replace("vast-42", "vast-43"))
    with pytest.raises(ValueError, match="live trainers"):
        prompt_peer.resolve_peer(_args(), **training_node)


def test_authenticated_wrong_instance_never_falls_back(monkeypatch, training_node):
    calls = []

    def mismatch(args, **kwargs):
        calls.append(args)
        return subprocess.CompletedProcess(args, 21, "")

    monkeypatch.setattr(subprocess, "run", mismatch)
    with pytest.raises(ValueError, match="mismatch"):
        prompt_peer.resolve_peer(_args(), **training_node)
    assert len(calls) == 1


def test_two_stale_observations_cannot_reselect_a_previous_instance(training_node):
    monitor = training_node["monitor"]
    for filename in ("status.json", "live.json"):
        path = monitor / filename
        doc = json.loads(path.read_text())
        row = doc["nodes"][1] if "nodes" in doc else doc
        row["observed_at"] = "2000-01-01T00:00:00+00:00"
        path.write_text(json.dumps(doc))
        if filename == "status.json":
            assert prompt_peer.training_instance(monitor) == "42"
    with pytest.raises(ValueError, match="live trainers"):
        prompt_peer.training_instance(monitor)


@pytest.mark.parametrize("previous", ["41", "42", None])
def test_history_only_sends_current_instance_baseline(monkeypatch, tmp_path, previous):
    peer = prompt_peer.PromptPeer("root@train.example", 2222, "42", "direct", ["ssh"])
    monkeypatch.setattr(inventory_prompt_history, "resolve_peer", lambda args: peer)
    # Keep the CLI test independent of the machine's real conversation history.
    monkeypatch.setattr(inventory_prompt_history, "collect", lambda node, *args: prompt_history.collect(node, []))
    baseline = {"node": "Vastai1T", "instance_id": previous, "seen": []}
    path = tmp_path / "previous.json"
    path.write_text(json.dumps(baseline))
    out = tmp_path / "audit"

    def extract(args, **kwargs):
        request = json.loads(kwargs["input"])
        assert request["baseline"] == (baseline if previous == "42" else {})
        assert "/root/stockAgent/.codex/archived_sessions" in request["roots"]
        result = prompt_history.collect("Vastai1T", [str(tmp_path / ".codex/sessions")])
        return subprocess.CompletedProcess(args, 0, json.dumps(result))

    monkeypatch.setattr(subprocess, "run", extract)
    monkeypatch.setattr(sys, "argv", ["inventory", "--output", str(out), "--vast-baseline", str(path)])
    assert inventory_prompt_history.main() == 0
    summary = json.loads((out / "summary.json").read_text())
    assert summary["vast_baseline_used"] == (previous == "42")
    assert summary["nodes"]["Vastai1T"]["files"] == 0 and summary["peer_error"] is None
    assert set(summary["roots"]["Vastai1T"].values()) == {"absent"}
    assert json.loads((out / "Vastai1T_session_inventory.json").read_text())["instance_id"] == "42"


def test_reviewed_plan_rejects_remote_edit_before_any_write(monkeypatch, tmp_path):
    peer = prompt_peer.PromptPeer("root@train.example", 2222, "42", "direct", ["ssh"])
    monkeypatch.setattr(sync_codex_skills, "resolve_peer", lambda args: peer)
    entry = "user/example/SKILL.md"
    remote = {entry: skill_sync.record(b"---\nname: example\ndescription: Example\n---\n")}

    def probe(args, **kwargs):
        assert json.loads(kwargs["input"])["action"] == "inventory"
        result = {"contract": skill_sync.CONTRACT, "files": remote}
        return subprocess.CompletedProcess(args, 0, json.dumps(result))

    monkeypatch.setattr(subprocess, "run", probe)
    plan, state = tmp_path / "preview", tmp_path / "state"
    args = ["sync", "--state-root", str(state), "--local-user-root", str(tmp_path / "user/skills"),
            "--local-repo-root", str(tmp_path / "repo/skills")]
    monkeypatch.setattr(sys, "argv", [*args, "--output", str(plan)])
    assert sync_codex_skills.main() == 0
    remote[entry] = skill_sync.record(skill_sync.content(remote[entry]) + b"updated\n")
    monkeypatch.setattr(sys, "argv", [*args, "--apply", "--output", str(tmp_path / "apply"),
                                     "--reviewed-plan", str(plan)])
    with pytest.raises(skill_sync.SkillSyncError, match="changed since review"):
        sync_codex_skills.main()
    assert not (state / "base.json").exists() and not (tmp_path / "user/skills").exists()
