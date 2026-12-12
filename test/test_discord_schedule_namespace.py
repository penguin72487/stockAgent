"""Scoped deployment settings are writable without making frozen code writable."""
import json
import hashlib
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import switch_tw_day_trade_strategy as switch
from stockagent.live import service_code_release as releases


def fixture_env(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    env = root / "services/discord_bot/.env"
    env.parent.mkdir(parents=True)
    content = "EXAMPLE_SECRET=preserve-private-bytes\nSTOCKAGENT_SCHEDULED_MARKETS=first,second\nOTHER=same\n"
    env.write_text(content)
    env.chmod(0o600)
    monkeypatch.setattr(switch, "REPO_ROOT", root)
    monkeypatch.setenv(releases.ENVIRONMENT, str(tmp_path / "release.json"))
    monkeypatch.setenv("STOCKAGENT_DISCORD_ENV_FILE", str(env))
    def control(root, *, action="inspect", namespace_pid=1, text=None, expected_bytes=None, expected_signature=None):
        assert root == env.parents[2] and namespace_pid == 1
        info = env.stat()
        signature = [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_nlink]
        if action == "replace":
            assert env.read_bytes() == expected_bytes and signature == expected_signature
            switch.atomic_write_text(env, text, durable=True, mode=0o600)
        return {"status": "replaced" if action == "replace" else "inspected",
            "sha256": hashlib.sha256(env.read_bytes()).hexdigest(), "signature": signature, "mode": 0o600}
    monkeypatch.setattr(releases, "control_live_env", control)
    run = tmp_path / "evidence"
    run.mkdir()
    return env, run, content


def test_canonical_schedule_uses_manager_alias_and_preserves_secrets(tmp_path, monkeypatch):
    env, run, original = fixture_env(tmp_path, monkeypatch)
    delegate = releases.control_live_env
    paths = []
    def checked(root, **kwargs):
        paths.append(root)
        assert kwargs["expected_bytes"] == original.encode()
        return delegate(root, **kwargs)
    monkeypatch.setattr(releases, "control_live_env", checked)
    receipt = switch._ensure_discord_deployment_schedule("added", run_dir=run)
    assert len(paths) == 1
    assert "EXAMPLE_SECRET=preserve-private-bytes\n" in env.read_text()
    assert "OTHER=same\n" in env.read_text()
    assert "STOCKAGENT_SCHEDULED_MARKETS=first,second,added\n" in env.read_text()
    assert env.stat().st_mode & 0o777 == 0o600
    assert receipt["env_path"] == str(env)
    assert receipt["write_path_contract"] == "canonical_manager_namespace_env_replace_v1"
    assert "preserve-private-bytes" not in json.dumps(receipt)


def test_explicit_noncanonical_test_or_operator_env_is_not_redirected(tmp_path, monkeypatch):
    canonical, run, _original = fixture_env(tmp_path, monkeypatch)
    custom = tmp_path / "custom.env"
    custom.write_text("OTHER=custom\n")
    before = canonical.read_bytes()
    receipt = switch._ensure_discord_deployment_schedule("added", run_dir=run, env_path=custom)
    assert receipt["write_path_contract"] == "explicit_environment_path_v1"
    assert canonical.read_bytes() == before
    assert custom.read_text().startswith("OTHER=custom\n")


def test_bound_input_mismatch_fails_before_any_update(tmp_path, monkeypatch):
    env, run, original = fixture_env(tmp_path, monkeypatch)
    real_stat = Path.stat
    def changed(path, *args, **kwargs):
        result = real_stat(path, *args, **kwargs)
        return SimpleNamespace(st_dev=result.st_dev, st_ino=-1) if path == env else result
    monkeypatch.setattr(Path, "stat", changed)
    with pytest.raises(RuntimeError, match="bound native input"):
        switch._ensure_discord_deployment_schedule("added", run_dir=run)
    assert env.read_text() == original


def test_missing_binding_cannot_be_replaced_with_a_writable_code_directory(tmp_path, monkeypatch):
    env, run, original = fixture_env(tmp_path, monkeypatch)
    monkeypatch.setattr(releases, "mount_bindings", lambda *_args: [])
    with pytest.raises(RuntimeError, match="unique canonical live-input"):
        switch._ensure_discord_deployment_schedule("added", run_dir=run)
    assert env.read_text() == original


def test_native_symlink_input_is_not_an_atomic_replace_target(tmp_path, monkeypatch):
    env, _run, original = fixture_env(tmp_path, monkeypatch)
    saved = tmp_path / "private-env"
    env.rename(saved)
    env.symlink_to(saved)
    with pytest.raises(RuntimeError, match="bound native input"):
        switch._discord_environment_bound_path(env)
    assert saved.read_text() == original


def test_unsealed_explicit_writer_retains_normal_atomic_path(tmp_path, monkeypatch):
    env, run, _original = fixture_env(tmp_path, monkeypatch)
    monkeypatch.delenv(releases.ENVIRONMENT)
    assert switch._discord_environment_bound_path(env) == env
    receipt = switch._ensure_discord_deployment_schedule("added", run_dir=run)
    assert receipt["write_path_contract"] == "explicit_environment_path_v1"


def test_future_deadline_reuses_exact_environment_inode(tmp_path, monkeypatch):
    env, run, _original = fixture_env(tmp_path, monkeypatch)
    first = switch._ensure_discord_deployment_schedule("added", run_dir=run)
    before, inode = env.read_bytes(), env.stat().st_ino
    monkeypatch.setattr(releases, "control_live_env", lambda *_a, **_k: pytest.fail("unchanged env must not be replaced"))
    second = switch._ensure_discord_deployment_schedule("added", run_dir=run)
    assert first["environment_changed"] is True and second["environment_changed"] is False
    assert env.read_bytes() == before and env.stat().st_ino == inode


def test_ready_consumer_does_not_refresh_an_expired_unused_deadline(tmp_path, monkeypatch):
    env, run, _original = fixture_env(tmp_path, monkeypatch)
    env.write_text(env.read_text() + "STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL=2000-01-01T00:00:00+08:00\n")
    before, inode = env.read_bytes(), env.stat().st_ino
    monkeypatch.setattr(releases, "control_live_env", lambda *_a, **_k: pytest.fail("ready owner needs no env update"))
    receipt = switch._ensure_discord_deployment_schedule("first", run_dir=run, request_warmup=False)
    assert receipt["environment_changed"] is False
    assert env.read_bytes() == before and env.stat().st_ino == inode


@pytest.mark.parametrize("current", [True, False])
def test_engine_env_inspection_compares_actual_namespaces(tmp_path, monkeypatch, current):
    monkeypatch.setattr(releases, "configured_release", lambda *_a, **_k: tmp_path / "release.json")
    monkeypatch.setattr(releases, "native_owner_pid", lambda *_a, **_k: 123)
    calls = []
    def inspect(_root, *, namespace_pid=1):
        calls.append(namespace_pid)
        return {"signature": [7, 100 if current or namespace_pid == 1 else 200, 10]}
    monkeypatch.setattr(releases, "control_live_env", inspect)
    assert switch._native_engine_env_input_current() is current
    assert calls == [1, 123]


@pytest.mark.parametrize("action,pid", [("replace", 123), ("inspect", 0), ("inspect", -1), ("inspect", True), ("unknown", 1)])
def test_namespace_env_control_rejects_broad_write_or_unknown_scope(tmp_path, action, pid):
    with pytest.raises(ValueError, match="control scope"):
        releases.control_live_env(tmp_path, action=action, namespace_pid=pid)


def test_namespace_env_transport_keeps_credentials_out_of_argv_and_receipt(tmp_path, monkeypatch):
    receipt = tmp_path / "release.json"
    receipt.write_text(json.dumps({"code": {"files": {"downloader/artifact_io.py": "f" * 64}}}))
    monkeypatch.setenv(releases.ENVIRONMENT, str(receipt))
    seen = []
    def invoke(argv, **kwargs):
        assert argv[:6] == ["nsenter", "--target=1", "--mount", "--root", "--wdns=/", "--"]
        assert "fixture-private" not in " ".join(argv)
        assert json.loads(kwargs["input"])["text"] == "KEY=fixture-private\n"
        seen.append(True)
        return SimpleNamespace(returncode=0, stdout='{"status":"replaced","signature":[1,2],"sha256":"safe"}', stderr="")
    monkeypatch.setattr(releases.subprocess, "run", invoke)
    result = releases.control_live_env(tmp_path, action="replace", text="KEY=fixture-private\n",
        expected_bytes=b"previous", expected_signature=[1,2,3,4,5,1])
    assert seen == [True] and "fixture-private" not in json.dumps(result)


def test_active_roster_uses_matching_promoted_research_state(tmp_path, monkeypatch):
    calls = []
    def specs(*_args, **kwargs):
        calls.append(kwargs)
        return [SimpleNamespace(market="seventh")], {}, {}
    monkeypatch.setattr(switch, "_mode_specs", specs)
    live = tmp_path / "accepted-live"
    _specs, _configs, markets = switch._active_specs(tmp_path / "markets", live_dir=live)
    assert markets == ["seventh"]
    assert calls == [{"include_disabled": False, "promoted_research_state_dir": live}]


def test_enabled_research_verify_still_calls_canonical_promotion_guard(tmp_path, monkeypatch):
    from stockagent.live import day_trade_addition
    config = SimpleNamespace(enabled=True, market="seventh", initial_capital=2_000_000.,
        current_capital=None, config_path=str(tmp_path / "model.yaml"), checkpoint_path=str(tmp_path / "model.pt"))
    experiment = SimpleNamespace(trading=SimpleNamespace(execution_mode="tw_day_trade", tw_day_trade_short_limit_up_penalty_rate=.07))
    monkeypatch.setattr(switch, "load_market_config", lambda *_a: config)
    monkeypatch.setattr(switch, "load_config", lambda *_a: experiment)
    monkeypatch.setattr(switch, "_require_requested_artifact", lambda *_a: None)
    seen = []
    def guard(**kwargs):
        seen.append(kwargs)
        raise RuntimeError("canonical promotion proof required")
    monkeypatch.setattr(day_trade_addition, "verify_promoted_research_admission", guard)
    args = SimpleNamespace(market_config=tmp_path / "market.yaml", live_dir=tmp_path / "live",
        add_mode=True, candidate_preflight=False, action="verify")
    with pytest.raises(RuntimeError, match="promotion proof required"):
        switch._build_plan(args)
    assert seen == [{"rate": .07, "live": tmp_path / "live", "market": "seventh",
        "initial_capital": 2_000_000., "checkpoint": tmp_path / "model.pt", "config": tmp_path / "model.yaml"}]


def test_unsealed_readonly_env_inspection_needs_no_write_authority(tmp_path, monkeypatch):
    monkeypatch.delenv(releases.ENVIRONMENT, raising=False)
    def invoke(argv, **kwargs):
        assert json.loads(kwargs["input"])["action"] == "inspect"
        return SimpleNamespace(returncode=0, stdout='{"status":"inspected","signature":[1,2],"sha256":"safe"}', stderr="")
    monkeypatch.setattr(releases.subprocess, "run", invoke)
    assert releases.control_live_env(tmp_path)["status"] == "inspected"
    with pytest.raises(ValueError, match="sealed operator"):
        releases.control_live_env(tmp_path, action="replace", text="x", expected_bytes=b"x", expected_signature=[1,2])
