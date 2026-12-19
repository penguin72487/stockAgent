from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from scripts.audit_git_content import git
from scripts import git_daily_checks as gates
from scripts import maintain_git_daily as daily


ROOT = Path(__file__).resolve().parents[1]
STATE_PATH = "stockagent-rate-limits-0/limiter.state"


@pytest.fixture
def checkout(tmp_path):
    repo, origin = tmp_path / "work", tmp_path / "origin.git"
    repo.mkdir()
    git(repo, "init", "--initial-branch=twRule")
    git(repo, "init", "--bare", "--initial-branch=twRule", str(origin))
    git(repo, "config", "user.email", "fixture@example.invalid")
    git(repo, "config", "user.name", "Fixture")
    git(repo, "remote", "add", "origin", str(origin))
    (repo / ".gitignore").write_bytes((ROOT / ".gitignore").read_bytes())
    (repo / "README.md").write_text("tracked source\n")
    (repo / STATE_PATH).parent.mkdir()
    (repo / STATE_PATH).write_text("runtime\n")
    git(repo, "add", "-f", "--", ".gitignore", "README.md", STATE_PATH)
    git(repo, "commit", "-m", "fixture baseline")
    git(repo, "push", "-u", "origin", "twRule")
    return repo, origin, tmp_path / "receipts"


def run_daily(checkout, *args):
    repo, origin, state = checkout
    completed = subprocess.run([sys.executable, str(ROOT / "scripts/maintain_git_daily.py"),
                                "--repo", str(repo), "--state-dir", str(state),
                                "--expected-url", str(origin), *args], capture_output=True, check=False)
    return completed.returncode, json.loads((state / "latest.json").read_text())


def test_plan_and_apply_only_remove_tracking_and_push_exact_revision(checkout):
    repo, origin, _ = checkout
    base = git(repo, "rev-parse", "HEAD")
    (repo / "README.md").write_text("private work in progress\n")
    (repo / "not_yet_reviewed.py").write_text("draft data\n")
    (repo / STATE_PATH).write_text("live runtime updates\n")
    code, plan = run_daily(checkout)
    assert code == 0 and plan["state"] == "planned" and plan["cleanup_paths"] == [STATE_PATH]
    assert git(repo, "rev-parse", "HEAD") == base
    assert git(repo, "diff", "--cached", "--name-only") == b""

    code, result = run_daily(checkout, "--apply")
    assert code == 0 and result["state"] == "pushed", result
    assert git(origin, "rev-parse", "twRule") == git(repo, "rev-parse", "HEAD")
    assert git(repo, "rev-parse", "origin/twRule") == git(repo, "rev-parse", "HEAD")
    assert git(repo, "diff", "--name-only", base.decode().strip(), "HEAD").decode().splitlines() == [STATE_PATH]
    assert git(repo, "diff", "--cached", "--name-only") == b""
    assert (repo / STATE_PATH).read_text() == "live runtime updates\n"
    assert (repo / "README.md").read_text() == "private work in progress\n"
    assert (repo / "not_yet_reviewed.py").is_file()
    assert run_daily(checkout, "--apply")[1]["state"] == "up_to_date"


def test_unrelated_staging_is_preserved_and_cleanup_can_retry(checkout):
    repo, origin, _ = checkout
    base = git(origin, "rev-parse", "twRule")
    (repo / "README.md").write_text("partial staged draft\n")
    git(repo, "add", "--", "README.md")
    staged = git(repo, "diff", "--cached", "--binary")
    code, result = run_daily(checkout, "--apply")
    assert code == 0 and result["cleanup_deferred"] == "unrelated_staged_changes"
    assert git(repo, "diff", "--cached", "--binary") == staged
    assert git(origin, "rev-parse", "twRule") == base


def test_retry_accepts_only_already_staged_runtime_removal(checkout):
    repo, _, _ = checkout
    git(repo, "rm", "--cached", "--", STATE_PATH)
    code, result = run_daily(checkout, "--apply")
    assert code == 0 and result["state"] == "pushed", result
    assert (repo / STATE_PATH).read_text() == "runtime\n"


def test_outgoing_exclusion_survives_a_later_deletion(checkout):
    repo, origin, _ = checkout
    base = git(origin, "rev-parse", "twRule")
    (repo / "model.pt").write_bytes(b"synthetic artifact")
    git(repo, "add", "-f", "--", "model.pt")
    git(repo, "commit", "-m", "accidentally committed an artifact")
    git(repo, "rm", "--cached", "--", "model.pt")
    git(repo, "commit", "-m", "drop artifact from tip")
    code, result = run_daily(checkout, "--apply")
    assert code == 75 and result["reason"] == "outgoing_paths_need_review"
    assert [row["path"] for row in result["outgoing_exclusions_or_review"]] == ["model.pt"]
    assert git(origin, "rev-parse", "twRule") == base


@pytest.mark.skipif(shutil.which("gitleaks") is None, reason="system Gitleaks unavailable")
@pytest.mark.parametrize("secret", [False, True])
def test_secret_scan_on_committed_content(checkout, secret):
    repo, origin, state = checkout
    base = git(origin, "rev-parse", "twRule")
    dummy = "ghp_" + "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    source = f'token = "{dummy}"\n' if secret else "reviewed_feature = True\n"
    (repo / "new_feature.py").write_text(source)
    git(repo, "add", "--", "new_feature.py")
    git(repo, "commit", "-m", "feature commit")
    code, result = run_daily(checkout, "--apply")
    if secret:
        assert code == 75 and result["reason"] == "secret_scan_findings", result
        assert git(origin, "rev-parse", "twRule") == base
        assert dummy not in (state / "latest.json").read_text()
    else:
        assert code == 0 and result["secret_scan_passed"] and result["state"] == "pushed", result
        assert git(origin, "rev-parse", "twRule") == git(repo, "rev-parse", "HEAD")


def test_remote_ahead_defers_and_does_not_untrack(checkout, tmp_path):
    repo, origin, _ = checkout
    peer = tmp_path / "peer"
    git(repo, "clone", "--branch", "twRule", str(origin), str(peer))
    git(peer, "-c", "user.email=fixture@example.invalid", "-c", "user.name=Fixture",
        "commit", "--allow-empty", "-m", "new peer commit")
    git(peer, "push", "origin", "twRule")
    ahead = git(peer, "rev-parse", "HEAD")
    code, result = run_daily(checkout, "--apply")
    assert code == 75 and result["reason"] == "remote_not_local_ancestor"
    assert git(origin, "rev-parse", "twRule") == ahead
    assert git(repo, "ls-files", "--", STATE_PATH)


def organize(checkout, monkeypatch, verifier):
    repo, origin, state = checkout
    state.mkdir(exist_ok=True)
    monkeypatch.setattr(daily, "verify_candidate", verifier)
    # Secret detection is covered by the real scanner test above. Exercise
    # the promotion transaction even on developers' machines without Gitleaks.
    monkeypatch.setattr(daily, "check_secrets", lambda *_: None)
    result = {}
    with daily.TemporaryDirectory(prefix="run-", dir=state) as temp:
        daily.maintain(repo, str(origin), Path(temp), result, apply=True, organize=True)
    return result


def test_organize_exact_candidate_and_preserve_edits_after_freeze(checkout, monkeypatch):
    repo, origin, _ = checkout
    (repo / "scripts").mkdir()
    (repo / "scripts/example.py").write_text("example = 1\n")
    (repo / "README.md").write_text("confirmed documentation\n")
    (repo / "local[1].db").write_bytes(b"private")
    (repo / "unknown.csv").write_text("unknown\n")
    (repo / "credentials.json").write_text("{}\n")
    tested = []

    def verify(candidate, changed, topics, logs, checks):
        assert (candidate / "scripts/example.py").read_text() == "example = 1\n"
        assert not (candidate / "local[1].db").exists()
        assert not (candidate / "credentials.json").exists()
        assert not (candidate / "unknown.csv").exists()
        assert not (candidate / STATE_PATH).exists()
        tested.append(git(candidate, "rev-parse", "HEAD").decode().strip())
        (repo / "scripts/example.py").write_text("example = 2\n")
        return True

    result = organize(checkout, monkeypatch, verify)
    assert result["state"] == "pushed"
    assert tested == [result["remote_after"]] == [result["tested_sha"]]
    assert len(result["commits"]) == 3
    assert result["review"][0]["path"] == "unknown.csv"
    assert git(repo, "diff", "--cached", "--name-only") == b""
    assert git(repo, "diff", "--name-only") == b"scripts/example.py\n"
    assert git(origin, "show", "twRule:scripts/example.py") == b"example = 1\n"
    assert (repo / "scripts/example.py").read_text() == "example = 2\n"
    assert (repo / STATE_PATH).read_text() == "runtime\n"
    assert git(repo, "check-ignore", "--", "local[1].db", "local1.db") == b"local[1].db\n"
    assert (repo / "local[1].db").read_bytes() == b"private"


@pytest.mark.parametrize("block", ["tests", "staged", "ignore", "new_tip"])
def test_organize_defers_without_workspace_overwrite(checkout, monkeypatch, block):
    repo, origin, _ = checkout
    before = git(repo, "rev-parse", "HEAD")
    index = git(repo, "ls-files", "--stage")
    (repo / "README.md").write_text("changed\n")
    (repo / "local.db").write_bytes(b"private")

    def verify(*args):
        if block == "staged":
            git(repo, "add", "--", "README.md")
        if block == "ignore":
            (repo / ".gitignore").write_text("# other writer\n")
        if block == "new_tip":
            git(repo, "commit", "--allow-empty", "-m", "concurrent tip")
        return block != "tests"

    with pytest.raises(daily.Deferred):
        organize(checkout, monkeypatch, verify)
    assert git(origin, "rev-parse", "twRule") == before
    if block != "new_tip":
        assert git(repo, "rev-parse", "HEAD") == before
    if block == "staged":
        assert git(repo, "diff", "--cached", "--name-only") == b"README.md\n"
    else:
        assert git(repo, "ls-files", "--stage") == index
    if block == "ignore":
        assert (repo / ".gitignore").read_text() == "# other writer\n"
    assert (repo / "local.db").read_bytes() == b"private"


def test_source_gate_parses_shell_without_running_it(tmp_path):
    marker = tmp_path / "must-not-exist"
    script = tmp_path / "source.sh"
    script.write_text(f"touch '{marker}'\n")
    gates.check_sources([str(script)])
    assert not marker.exists()
    script.write_text("if true; then\n")
    with pytest.raises(subprocess.CalledProcessError):
        gates.check_sources([str(script)])


@pytest.mark.parametrize("suffix", ["py", "toml", "json", "yaml", "yml"])
def test_source_gate_rejects_incomplete_documents(tmp_path, suffix):
    import yaml

    source = tmp_path / f"file.{suffix}"
    source.write_text("[")
    with pytest.raises((SyntaxError, ValueError, yaml.YAMLError)):
        gates.check_sources([str(source)])


def test_missing_node_passes_cannot_publish(tmp_path, monkeypatch):
    def simulate(checkout, argv, log):
        return {"exit_code": 0, "passed": 0 if log.stem == "node" else 1}

    monkeypatch.setattr(gates, "run_check", simulate)
    checks = {}
    assert not gates.verify_candidate(tmp_path, set(), {"web"}, tmp_path, checks)
    assert checks["node"]["passed"] == 0


@pytest.mark.parametrize("status, passed, valid", [(0, 4, True), (0, 0, False), (1, 4, False)])
def test_cuda_cold_suite_runs_once_outside_gpu_tests(tmp_path, monkeypatch, status, passed, valid):
    capacity = "test/test_completed_forward_capacity.py"
    file = tmp_path / capacity
    file.parent.mkdir()
    file.touch()
    calls = {}

    def simulate(checkout, argv, log):
        assert log.stem not in calls
        calls[log.stem] = argv
        if log.stem == "pytest_cold":
            return {"exit_code": status, "passed": passed}
        return {"exit_code": 0, "passed": 1}

    checks = {}
    monkeypatch.setattr(gates, "run_check", simulate)
    assert gates.verify_candidate(tmp_path, {capacity}, {"research"}, tmp_path, checks) is valid
    assert calls["cuda"][-2:] == ["--require-cuda", "--strict"]
    assert calls["pytest_cold"][2:] == ["--cuda-cold", capacity]
    assert checks["cuda_cold_suites"] == [capacity]
    if valid:
        ordinary = calls["pytest"][2:]
        assert capacity not in ordinary
        assert "test/test_backtest_tensor_consistency.py" in ordinary
        assert sorted([*ordinary, capacity]) == checks["python_suites"]


def test_cuda_cold_gate_does_not_expand_selection(tmp_path, monkeypatch):
    def simulate(checkout, argv, log):
        assert log.stem != "pytest_cold"
        return {"exit_code": 0, "passed": 1}

    checks = {}
    monkeypatch.setattr(gates, "run_check", simulate)
    assert gates.verify_candidate(tmp_path, set(), {"git"}, tmp_path, checks)
    assert "cuda_cold_suites" not in checks
