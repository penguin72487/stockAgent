"""A larger existing owner repairs a cold seed, not a stale GPU inference."""
import fcntl
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import run_discord_artifact_maintenance as runner
from stockagent.data.annual_cache_admission import CONTRACT
from stockagent.live.market_config import LiveMarketConfig


@pytest.fixture
def owner(tmp_path, monkeypatch):
    monkeypatch.setattr(runner, "ROOT", tmp_path)
    cfg = LiveMarketConfig(market="factorized", label="factorized", config_path="",
        completed_session_timeout_seconds=1800, completed_session_command=(
        str(tmp_path / "scripts/update_tw_day_trade_factorized_live.py"), "--phase", "completed"))
    path = tmp_path / "artifacts/data_preparation/tw_factorized_scale_cash_live_v1/updater_status.json"
    path.parent.mkdir(parents=True)
    state = {"status": "cache_warming_required", "error_type": "AnnualCacheBuildDeferred",
             "last_good_generation_retained": True, "admission": {"contract": CONTRACT}}
    path.write_text(json.dumps(state))
    manifest = path.parent / "current/factorized_manifest.json"
    manifest.parent.mkdir()
    manifest.write_text("{}")
    calls, emissions = [], []
    status = SimpleNamespace(market_open=False, data=SimpleNamespace(fresh=False))
    def command(got, *, bypass_cache):
        assert got is not cfg and bypass_cache is True
        assert got.market == cfg.market and got.completed_session_command[:-2] == cfg.completed_session_command
        assert got.completed_session_command[-2] == "--invocation-receipt"
        assert got.completed_session_timeout_seconds == runner.FACTORIZED_SOURCE_RECOVERY_SECONDS == 4800
        assert cfg.completed_session_timeout_seconds == 1800
        calls.append("canonical_source")
        path.write_text(json.dumps({"status": "verified"}))
        Path(got.completed_session_command[-1]).write_text(json.dumps({
            "contract": "factorized-source-invocation-v1", "phase": "completed",
            "status": "verified", "manifest": str(manifest)}))
    bot = SimpleNamespace(_ensure_signal_ready=lambda _: status,
                          _completed_session_publication_ready=lambda _: True,
                          _run_completed_session_command=command)
    monkeypatch.setattr(runner, "_load_discord_bot", lambda: bot)
    monkeypatch.setattr(runner, "_emit", lambda **event: emissions.append(event))
    return cfg, path, state, status, bot, calls, emissions


def test_the_existing_owner_can_repair_before_the_derived_panel_is_fresh(owner):
    cfg, _path, _state, _status, _bot, calls, emissions = owner
    assert runner._recover_deferred_factorized_source(cfg)
    assert calls == ["canonical_source"]
    assert [e["status"] for e in emissions] == ["factorized_cache_warming_started",
                                               "factorized_cache_warming_verified"]
    assert all(event["model_executed"] is False for event in emissions)
    assert runner._recover_deferred_factorized_source(cfg)
    assert calls == ["canonical_source"]  # No repeated source command after acceptance.


@pytest.mark.parametrize("field,value", [("phase", "completed"), ("error_type", "unknown"),
    ("model_executed", True), ("last_good_generation_retained", False)])
def test_unverified_preopen_hint_cannot_trigger_background_preparation(owner, field, value):
    cfg, path, _state, _status, _bot, calls, _emissions = owner
    state = {"status": "projection_refresh_required", "phase": "preopen",
        "error_type": "FactorizedPreopenProjectionPending", "model_executed": False,
        "last_good_generation_retained": True}
    state[field] = value
    path.write_text(json.dumps(state))
    with pytest.raises(ValueError, match="unverified factorized"):
        runner._recover_deferred_factorized_source(cfg)
    assert calls == []


@pytest.mark.parametrize("blocked", ["open", "publication"])
def test_recovery_cannot_bypass_live_session_or_official_publication(owner, blocked):
    cfg, _path, _state, status, bot, calls, emissions = owner
    if blocked == "open":
        status.market_open = True
    else:
        bot._completed_session_publication_ready = lambda _: False
    assert runner._recover_deferred_factorized_source(cfg) is False
    assert calls == [] and emissions[-1]["model_executed"] is False


def test_priority_session_source_recovery_still_requires_verified_official_close(owner):
    cfg, _path, _state, status, bot, calls, _emissions = owner
    status.market_open = True
    bot._completed_session_publication_ready = lambda _: False
    assert runner._recover_deferred_factorized_source(cfg, allow_market_open=True) is False
    assert calls == []
    bot._completed_session_publication_ready = lambda _: True
    assert runner._recover_deferred_factorized_source(cfg, allow_market_open=True)
    assert calls == ["canonical_source"]


@pytest.mark.parametrize("state_name", ["verified", "already_current", "failed_retryable", "waiting_source"])
def test_ordinary_cache_pass_does_not_invoke_any_source_command(owner, state_name):
    cfg, path, _state, _status, _bot, calls, emissions = owner
    path.write_text(json.dumps({"status": state_name}))
    assert runner._recover_deferred_factorized_source(cfg)
    assert calls == emissions == []


def test_another_market_updater_cannot_consume_the_request(owner):
    cfg, _path, _state, _status, _bot, calls, _emissions = owner
    cfg.completed_session_command = ("scripts/another_source.py",)
    assert runner._recover_deferred_factorized_source(cfg)
    assert calls == []


@pytest.mark.parametrize("change", ["contract", "error", "retained"])
def test_unverified_request_never_invokes_the_configured_source(owner, change):
    cfg, path, state, _status, _bot, calls, _emissions = owner
    if change == "contract":
        state["admission"]["contract"] = "unknown"
    elif change == "error":
        state["error_type"] = "SomeOtherFailure"
    else:
        state["last_good_generation_retained"] = False
    path.write_text(json.dumps(state))
    with pytest.raises(ValueError, match="unverified factorized"):
        runner._recover_deferred_factorized_source(cfg)
    assert calls == []


def test_transport_success_is_not_accepted_source_recovery(owner):
    cfg, path, _state, _status, bot, calls, _emissions = owner
    def shared_only(*_a, **_kw):
        path.write_text(json.dumps({"status": "verified"}))
        calls.append("accepted_no_invocation_receipt")
    bot._run_completed_session_command = shared_only
    with pytest.raises(RuntimeError, match="no accepted invocation receipt"):
        runner._recover_deferred_factorized_source(cfg)


def test_other_phase_cannot_overwrite_this_invocations_acceptance(owner):
    cfg, path, _state, _status, bot, calls, emissions = owner
    command = bot._run_completed_session_command

    def interleaved(got, *, bypass_cache):
        command(got, bypass_cache=bypass_cache)
        path.write_text(json.dumps({"status": "failed_retryable", "phase": "preopen"}))

    bot._run_completed_session_command = interleaved
    assert runner._recover_deferred_factorized_source(cfg)
    assert calls == ["canonical_source"]
    assert json.loads(path.read_text())["phase"] == "preopen"
    accepted = path.with_name("completed_source_acceptance.json")
    assert emissions[-1]["acceptance_receipt"] == str(accepted)
    receipt = json.loads(accepted.read_text())
    assert receipt["phase"] == "completed" and receipt["status"] == "verified"
    assert Path(receipt["manifest"]).resolve() == (path.parent / "current/factorized_manifest.json").resolve()


def test_lightweight_close_bridge_defers_cold_warming_before_loading_any_owner(owner, monkeypatch):
    cfg, _path, _state, _status, _bot, calls, emissions = owner
    monkeypatch.setattr(runner, "_load_discord_bot", lambda: pytest.fail("bridge must not load a source owner"))
    assert runner._recover_deferred_factorized_source(cfg, allow_warming=False) is False
    assert calls == []
    assert emissions[-1]["reason"] == "isolated_source_owner_required"
    assert emissions[-1]["owner_unit"] == runner.ARTIFACT_OWNER_UNIT
    assert emissions[-1]["model_executed"] is False


def test_canonical_relative_command_is_bound_to_the_repository_not_shell_cwd(owner):
    cfg, _path, _state, _status, _bot, calls, _emissions = owner
    cfg.completed_session_command = ("scripts/update_tw_day_trade_factorized_live.py", "--phase", "completed")
    assert runner._recover_deferred_factorized_source(cfg)
    assert calls == ["canonical_source"]


def test_deferred_cold_market_does_not_block_other_close_cache_consumers(owner, monkeypatch):
    cfg, _path, _state, _status, bot, calls, emissions = owner
    other = SimpleNamespace(market="other", completed_session_command=("scripts/another_updater.py",))
    cached = []
    bot._resolve_market = lambda name: cfg if name == cfg.market else other
    bot._is_tw_daily_signal_market = lambda _cfg: True
    bot._run_completed_session_signal_cache_sync = lambda current: cached.append(current.market)
    bot._log_exception = lambda *_a: pytest.fail("normal deferral is not an exception")
    monkeypatch.setattr(runner, "_load_discord_bot", lambda: bot)
    assert runner._populate_postclose_signal_caches([cfg.market, other.market], allow_source_warming=False) == (2, 0, 1)
    assert calls == [] and cached == [other.market]
    assert emissions[-1]["reason"] == "isolated_source_owner_required"


@pytest.mark.parametrize("lease", [None, fcntl.LOCK_SH, fcntl.LOCK_EX])
def test_factorized_busy_probe_requires_a_live_exclusive_kernel_lease(owner, lease):
    cfg, path, _state, _status, _bot, _calls, _emissions = owner
    lock = path.with_name("prepare.lock")
    assert not runner._factorized_source_preparation_busy(cfg)
    with lock.open("a+") as handle:
        if lease is not None:
            fcntl.flock(handle.fileno(), lease)
        assert runner._factorized_source_preparation_busy(cfg) is (lease == fcntl.LOCK_EX)
        unrelated = SimpleNamespace(completed_session_command=("scripts/another_updater.py",))
        assert not runner._factorized_source_preparation_busy(unrelated)
    assert not runner._factorized_source_preparation_busy(cfg)


def test_active_producer_defers_only_its_market_without_another_child_or_attempt(owner, monkeypatch):
    cfg, path, _state, _status, bot, calls, emissions = owner
    other = SimpleNamespace(market="other", completed_session_command=("scripts/another_updater.py",))
    cached = []
    bot._resolve_market = lambda name: cfg if name == cfg.market else other
    bot._is_tw_daily_signal_market = lambda _cfg: True
    bot._run_completed_session_signal_cache_sync = lambda current: cached.append(current.market)
    bot._log_exception = lambda *_a: pytest.fail("normal producer wait is not an exception")
    before = path.read_bytes()
    with path.with_name("prepare.lock").open("a+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        assert runner._populate_postclose_signal_caches([cfg.market, other.market]) == (2, 0, 1)
    assert calls == [] and cached == [other.market]
    assert path.read_bytes() == before
    assert emissions[-1]["reason"] == "factorized_projection_in_progress"
    assert emissions[-1]["model_executed"] is False


def test_changed_loaded_code_stops_the_process_not_other_market_retry_budgets(owner, monkeypatch):
    from stockagent.live.completed_inference_cache import LoadedImplementationChanged

    cfg, path, _state, _status, bot, calls, _emissions = owner
    path.write_text(json.dumps({"status": "verified"}))
    bot._resolve_market = lambda _: cfg
    bot._is_tw_daily_signal_market = lambda _cfg: True
    def changed(_cfg):
        calls.append("cache")
        raise LoadedImplementationChanged()
    bot._run_completed_session_signal_cache_sync = changed
    bot._log_exception = lambda *_a: pytest.fail("global drift is not a per-market cache error")
    with pytest.raises(LoadedImplementationChanged):
        runner._populate_postclose_signal_caches([cfg.market, "next"])
    assert calls == ["cache"]


@pytest.mark.parametrize("source_result", ["ready", "waiting", "failed"])
def test_independent_close_caches_publish_before_cold_shared_source(
    owner, monkeypatch, source_result,
):
    from scripts import discord_postclose_wakeup as wakeup

    cfg, _path, _state, _status, bot, _calls, _emissions = owner
    configs = {
        cfg.market: cfg,
        "mgda": SimpleNamespace(market="mgda", completed_session_command=cfg.completed_session_command),
        "other_1": SimpleNamespace(market="other_1", completed_session_command=()),
        "other_2": SimpleNamespace(market="other_2", completed_session_command=()),
    }
    events = []
    bot._resolve_market = configs.__getitem__
    bot._is_tw_daily_signal_market = lambda _cfg: True
    bot._run_completed_session_signal_cache_sync = lambda current: events.append(("cache", current.market))
    bot._log_exception = lambda *_args: None
    monkeypatch.setattr(wakeup, "observe", lambda _root: {})
    monkeypatch.setattr(wakeup, "acknowledge", lambda *_args: True)

    def recover(current, *, allow_warming):
        assert allow_warming
        if runner._owns_factorized_source_updater(current):
            assert events[:2] == [("cache", "other_2"), ("cache", "other_1")]
            events.append(("source", current.market))
            if source_result == "failed":
                raise RuntimeError("source unavailable")
            return source_result == "ready"
        return True

    monkeypatch.setattr(runner, "_recover_deferred_factorized_source", recover)
    result = runner._populate_postclose_signal_caches(
        [cfg.market, "other_2", "mgda", "other_1"],
    )
    assert result == (4, 2 if source_result == "failed" else 0,
                      2 if source_result == "waiting" else 0)
    assert [name for kind, name in events if kind == "source"] == [cfg.market, "mgda"]
    assert [name for kind, name in events if kind == "cache"] == (
        ["other_2", "other_1", cfg.market, "mgda"]
        if source_result == "ready" else ["other_2", "other_1"]
    )


@pytest.mark.parametrize("accepted", [False, True])
def test_successful_builds_require_coherent_readback_before_completion(owner, monkeypatch, accepted):
    from scripts import discord_postclose_wakeup as wakeup

    cfg, _path, _state, _status, bot, _calls, emissions = owner
    cached = []
    bot._resolve_market = lambda _market: cfg
    bot._is_tw_daily_signal_market = lambda _cfg: True
    bot._run_completed_session_signal_cache_sync = lambda current: cached.append(current.market)
    monkeypatch.setattr(runner, "_recover_deferred_factorized_source", lambda *_a, **_kw: True)
    monkeypatch.setattr(wakeup, "observe", lambda _root: {"fingerprint": "before"})
    monkeypatch.setattr(wakeup, "acknowledge", lambda *_args: accepted)

    assert runner._populate_postclose_signal_caches([cfg.market]) == (1, 0, int(not accepted))
    assert cached == [cfg.market]  # Do not discard/re-run an already successful model.
    readback = [event for event in emissions if event["status"] == "postclose_wakeup_readback"]
    assert readback == [{"status": "postclose_wakeup_readback", "acknowledged": accepted,
                         "advisory_only": True}]
    waiting = [event for event in emissions if event["status"] == "postclose_cache_deferred"]
    assert bool(waiting) is not accepted
    if waiting:
        assert waiting[0]["reason"] == "canonical_readback_not_accepted"
