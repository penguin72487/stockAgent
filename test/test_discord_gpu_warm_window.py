import asyncio
import fcntl
import json
import threading
from datetime import datetime
from types import SimpleNamespace

import pytest

from services.discord_bot import bot as discord_bot
from stockagent.live.tw_public_source_guard import TWPublicSourceUpdatePending, live_tw_public_source_read_guard


def test_opening_negative_cache_waits_without_dispatch_and_releases_on_real_generation(tmp_path, monkeypatch):
    svc = discord_bot
    command = ("python", "scripts/activate_tw_public_opening_data.py", "--link", "data_tw_public")
    c = SimpleNamespace(market="native_a", pre_signal_command=command)
    path = tmp_path / "artifacts/data_refresh/tw_public/events/latest.json"
    path.parent.mkdir(parents=True)
    def write(stamp, version):
        path.write_text(json.dumps({"updated_at_taipei":stamp,"status":"degraded","datasets":{
            "mof_customs_trade":{"applied_version":version,"observed_version":version}}}))
    write("first", "v1")
    monkeypatch.setattr(svc, "ROOT", tmp_path)
    for name in ("_PRE_SIGNAL_SOURCE_EPOCH", "_PRE_SIGNAL_FAILURE_AT", "_PRE_SIGNAL_SUCCESS_AT"):
        monkeypatch.setattr(svc, name, {})
    monkeypatch.setattr(svc.bot, "_scheduled_activation_waits", {c.market: ("d", command)})
    monkeypatch.setattr(svc.bot, "_scheduled_retry_after", {"d":float("inf")})
    monkeypatch.setattr(svc.bot, "_scheduled_failure_counts", {"d":19})
    first = svc._opening_source_epoch(tmp_path, command)
    svc._remember_pre_signal_failure(command, "no accepted generation", epoch=first)
    assert svc._opening_activation_waiting(c, "d")
    assert not svc._opening_activation_waiting(SimpleNamespace(market="other"), "otherday")
    write("heartbeat", "v1")
    assert svc._opening_activation_waiting(c, "d")
    write("revision", "v2")
    assert not svc._opening_activation_waiting(c, "d")
    assert not svc.bot._scheduled_retry_after and not svc.bot._scheduled_failure_counts
    # A result for an input which changed while the child ran cannot poison the new cut.
    svc._remember_pre_signal_failure(command, "old in-flight rejection", epoch=first)
    assert svc._recent_pre_signal_failure(command) is None
    svc._remember_pre_signal_success(command, epoch=first)
    assert not svc._recent_pre_signal_success(command)
    assert svc._opening_source_epoch(tmp_path, ("python","other.py")) is None


def test_activation_negative_untracked_change_has_bounded_retry(monkeypatch, tmp_path):
    svc = discord_bot
    monkeypatch.setattr(svc, "ROOT", tmp_path)
    monkeypatch.setattr(svc, "_PRE_SIGNAL_FAILURE_AT", {})
    monkeypatch.setattr(svc, "_PRE_SIGNAL_SOURCE_EPOCH", {})
    clock = [100.]
    monkeypatch.setattr(svc.time, "monotonic", lambda: clock[0])
    cmd = ("python", "scripts/update_tw_day_trade_factorized_live.py", "--phase", "preopen")
    svc._remember_pre_signal_failure(cmd,"unavailable")
    clock[0] += 59.
    assert svc._recent_pre_signal_failure(cmd) == "unavailable"
    clock[0] += 1.
    assert svc._recent_pre_signal_failure(cmd) is None


def test_opening_lease_released_without_new_files_immediately_rechecks_only_affected_scope(tmp_path, monkeypatch):
    svc = discord_bot
    monkeypatch.setattr(svc, "ROOT", tmp_path)
    monkeypatch.setattr(svc, "_PRE_SIGNAL_FAILURE_AT", {})
    monkeypatch.setattr(svc, "_PRE_SIGNAL_SOURCE_EPOCH", {})
    stock = ("python", "scripts/activate_tw_public_opening_data.py")
    proj = ("python", "scripts/update_tw_day_trade_factorized_live.py", "--phase", "preopen")
    lease = tmp_path / "artifacts/data_preparation/tw_factorized_scale_cash_live_v1/prepare.lock"
    lease.parent.mkdir(parents=True); lease.touch(); before = svc._opening_source_epoch(tmp_path, stock)
    with lease.open("rb") as h:
        fcntl.flock(h, fcntl.LOCK_EX | fcntl.LOCK_NB)
        svc._remember_pre_signal_failure(proj, "source in use")
        assert svc._recent_pre_signal_failure(proj) and svc._opening_source_epoch(tmp_path, stock) == before
    assert svc._recent_pre_signal_failure(proj) is None and svc._opening_source_epoch(tmp_path, stock) == before


def test_actual_prefetch_writer_wait_wakes_first_tick_without_an_extra_scheduled_attempt(tmp_path, monkeypatch):
    svc = discord_bot
    lease = tmp_path / "tw-public-refresh.lock"; lease.touch()
    monkeypatch.setattr(svc.bot,"_scheduled_writer_waits",{"a":("today",lease)})
    monkeypatch.setattr(svc.bot,"_scheduled_activation_waits",{})
    monkeypatch.setattr(svc.bot,"_scheduled_retry_after",{"today":float("inf")})
    monkeypatch.setattr(svc.bot,"_scheduled_failure_counts",{"today":2})
    with lease.open("rb") as h:
        fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
        assert svc._opening_activation_waiting(SimpleNamespace(market="a"),"today")
        assert not svc._opening_activation_waiting(SimpleNamespace(market="b"),"another")
    assert not svc._opening_activation_waiting(SimpleNamespace(market="a"),"today")
    assert not svc.bot._scheduled_retry_after and not svc.bot._scheduled_writer_waits


def test_one_proven_cuda_fault_blocks_only_same_device_and_is_retryable(monkeypatch):
    svc = discord_bot
    clock = [100.]
    guard = svc.DeviceRetry(lambda: clock[0])
    monkeypatch.setattr(svc, "_NATIVE_CUDA_RETRY", guard)
    devices = {"a":"cuda", "b":"cuda", "c":"cuda:1", "d":"cpu"}
    monkeypatch.setattr(svc,"_resolve_market",lambda m:SimpleNamespace(device=devices[m]))
    monkeypatch.setattr(svc,"_signal_kwargs",lambda **kw: {"config_path":kw["market"]})
    monkeypatch.setattr(svc,"_write_startup_inference_warmup_status",lambda **kw:None)
    monkeypatch.setattr(svc,"_log_exception",lambda *_a:None)
    calls=[]
    def infer(**kw):
        name=kw["config_path"]; calls.append(name)
        if name=="a": raise RuntimeError("CUDA error: unknown error")
        return SimpleNamespace(summary={})
    monkeypatch.setattr(svc,"generate_live_signal",infer)
    rows=[]; svc._warm_startup_markets(devices, rows, "stamp", lambda path:True)
    assert calls==["a","c","d"] and [r["status"] for r in rows]==["failed","waiting_device","ready","ready"]
    assert not rows[1]["model_executed"] and rows[1]["origin_market"]=="a"
    clock[0]+=3; svc._warm_startup_markets(["b"],rows,"stamp",lambda path:True)
    assert rows[-1]["status"]=="ready" and calls[-1]=="b"
    for error in (RuntimeError("CUDA out of memory"), ValueError("CUDA error: unknown error")):
        guard.failed("cuda",error,"x"); assert guard.waiting("cuda") is None


def _source_fixture(tmp_path, name):
    base = tmp_path / name
    source = base / "data"
    stocks = source / "stocks"
    stocks.mkdir(parents=True)
    (source / "twse_daily_ohlcv.parquet").write_bytes(b"source guard marker, not a financial fixture")
    (base / ".locks").mkdir()
    return stocks, base / ".locks/tw-public-refresh.lock"


def test_startup_batch_reuses_one_source_epoch_and_releases_after_all_modes(monkeypatch, tmp_path):
    stocks, lock = _source_fixture(tmp_path, "first")
    monkeypatch.setattr(discord_bot, "_load_experiment_config_cached", lambda _: SimpleNamespace(
        data=SimpleNamespace(parquet_root=stocks)))
    calls = []
    with discord_bot._startup_warmup_source_epochs() as admit:
        assert admit("first.yaml") is False
        with live_tw_public_source_read_guard(stocks, share_generation=True) as first:
            assert first.get("scan", lambda: calls.append("scan") or (1, 2)) == (1, 2)
        assert admit("second.yaml") is True
        with live_tw_public_source_read_guard(stocks, share_generation=True) as second:
            assert first is second
            assert second.get("scan", lambda: pytest.fail("same leased source scanned twice")) == (1, 2)
        with lock.open("a+") as writer:
            with pytest.raises(BlockingIOError):
                fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
    assert calls == ["scan"]
    with lock.open("a+") as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
    with live_tw_public_source_read_guard(stocks, share_generation=True) as new_epoch:
        assert new_epoch is not first
        assert new_epoch.get("scan", lambda: (3, 4)) == (3, 4)


def test_startup_batch_keeps_failed_root_separate_and_retries_with_a_new_epoch(monkeypatch, tmp_path):
    first, lock = _source_fixture(tmp_path, "busy")
    second, _ = _source_fixture(tmp_path, "independent")
    monkeypatch.setattr(discord_bot, "_load_experiment_config_cached", lambda name: SimpleNamespace(
        data=SimpleNamespace(parquet_root=first if "busy" in name else second)))
    with lock.open("a+") as writer:
        fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with discord_bot._startup_warmup_source_epochs() as admit:
            with pytest.raises(TWPublicSourceUpdatePending) as initial:
                admit("busy.yaml")
            fcntl.flock(writer, fcntl.LOCK_UN)
            with pytest.raises(TWPublicSourceUpdatePending) as repeated:
                admit("busy.yaml")
            assert initial.value is repeated.value  # A half-batch cannot change generations.
            assert admit("independent.yaml") is False
    with discord_bot._startup_warmup_source_epochs() as admit:
        assert admit("busy.yaml") is False


@pytest.mark.parametrize("errors,expected", [
    ([("TWPublicSourceUpdatePending", True)], 15.0),
    ([("TWPublicSourceUpdatePending", True), ("TWPublicSourceUpdatePending", True)], 15.0),
    ([("TWPublicSourceUpdatePending", False)], 240.0),
    ([("TWPublicSourceUpdatePending", True), ("RuntimeError", True)], 240.0),
    ([], 240.0),
])
def test_source_writer_retry_does_not_inherit_model_backoff_or_relax_other_failures(monkeypatch, errors, expected):
    monkeypatch.setattr(discord_bot, "_env_float", lambda _key, default: default)
    receipt = {"markets": [{"status": "ready"}, *[
        {"status": "failed", "error_type": name, "retryable": retryable} for name, retryable in errors]]}
    assert discord_bot._startup_warmup_receipt_retry_delay_seconds(receipt, 3) == expected


@pytest.mark.parametrize("clock,release_allowed,warm_deferred", [
    ("06:59:59", True, True), ("07:00:00", True, True), ("07:30:00", True, True),
    ("08:04:59", True, True), ("08:05:00", False, False), ("08:14:59", False, False),
    ("08:15:00", False, True), ("09:02:00", False, True), ("09:20:00", False, False),
    ("13:19:59", False, False), ("13:20:00", False, True), ("13:30:00", True, True),
    ("17:00:00", True, True),
])
def test_shared_warm_and_release_window_preserves_opening_and_close_boundaries(
    monkeypatch, clock, release_allowed, warm_deferred,
):
    cfg = SimpleNamespace(market="cash", timezone="Asia/Taipei", day_trade_simulation_enabled=True,
                          preopen_prepare_time="08:15", open_time="09:00", close_time="13:30")
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(f"2026-10-14T{clock}+08:00")
    monkeypatch.setattr(discord_bot, "datetime", Clock)
    monkeypatch.setattr(discord_bot, "_env_float", lambda _key, default: default)
    monkeypatch.setattr(discord_bot, "_deployment_warmup_window_open", lambda: False)
    monkeypatch.setattr(discord_bot, "_scheduled_markets", lambda: [cfg.market])
    monkeypatch.setattr(discord_bot, "_resolve_market", lambda _: cfg)
    monkeypatch.setattr(discord_bot, "_scheduled_market_session_day", lambda *_: (True, "verified"))
    monkeypatch.setattr(discord_bot, "_day_trade_schedule_state", lambda *_: "retry")
    monkeypatch.setattr(discord_bot, "_opening_critical_work_pending", lambda: False)
    monkeypatch.setattr(discord_bot.bot, "_opening_attempt_started_monotonic", None)
    assert discord_bot._offhours_gpu_cache_release_allowed() is release_allowed
    assert discord_bot._startup_inference_warmup_must_defer() is warm_deferred


@pytest.mark.parametrize("lead,expected", [
    (600, 485), (120, 493), (1, 494), (9000, 420),
    (float("nan"), 485), (float("inf"), 485), ("invalid", 485),
])
def test_lead_override_is_bounded_and_invalid_values_use_measured_default(monkeypatch, lead, expected):
    cfg = SimpleNamespace(preopen_prepare_time="08:15")
    monkeypatch.setattr(discord_bot, "_env_float", lambda *_args: float(lead))
    assert discord_bot._startup_gpu_protection_start_minutes(cfg) == expected


@pytest.mark.parametrize("prepare", ["invalid", "25:00", "08:75", "-1:00"])
def test_unknown_prepare_clock_retains_original_fail_closed_protection(monkeypatch, prepare):
    assert discord_bot._startup_gpu_prepare_minutes(SimpleNamespace(preopen_prepare_time=prepare)) is None
    assert discord_bot._startup_gpu_protection_start_minutes(SimpleNamespace(preopen_prepare_time=prepare)) == 420


@pytest.mark.parametrize("released", [False, True])
def test_released_models_cannot_leave_a_sticky_process_hot_flag(monkeypatch, released):
    monkeypatch.setattr(discord_bot, "release_idle_live_cuda_cache", lambda: released)
    monkeypatch.setattr(discord_bot.bot, "_startup_inference_warmup_complete", True)
    monkeypatch.setattr(discord_bot.bot, "_startup_inference_warmup_failure_count", 3)
    monkeypatch.setattr(discord_bot.bot, "_startup_inference_warmup_retry_after", 100.0)
    monkeypatch.setattr(discord_bot.bot, "_startup_inference_warmup_terminal", True)
    with discord_bot._MODEL_INFERENCE_LOCK:
        assert discord_bot._release_live_cuda_cache_owned() is released
    assert discord_bot.bot._startup_inference_warmup_complete is (not released)
    assert discord_bot.bot._startup_inference_warmup_terminal  # No indefinite retry of permanent failures.
    assert discord_bot.bot._startup_inference_warmup_failure_count == (0 if released else 3)
    assert discord_bot.bot._startup_inference_warmup_retry_after == (0.0 if released else 100.0)


@pytest.fixture
def idle_model_cache(monkeypatch):
    """No network, filesystem publication, model load or CUDA in these probes."""
    releases = []
    monkeypatch.setattr(discord_bot, "_deployment_warmup_window_open", lambda: False)
    monkeypatch.setattr(discord_bot, "_scheduled_markets", lambda: [])
    monkeypatch.setattr(discord_bot, "_opening_critical_work_pending", lambda: False)
    monkeypatch.setattr(discord_bot, "release_idle_live_cuda_cache", lambda: releases.append("release") or True)
    monkeypatch.setattr(discord_bot.bot, "_postclose_fast_cache_batches", 0, raising=False)
    monkeypatch.setattr(discord_bot.bot, "_postclose_fast_cache_inflight", {})
    monkeypatch.setattr(discord_bot.bot, "_startup_inference_warmup_complete", False)
    monkeypatch.setattr(discord_bot.bot, "_startup_inference_warmup_failure_count", 0)
    monkeypatch.setattr(discord_bot.bot, "_startup_inference_warmup_retry_after", 0.0)
    return releases


@pytest.mark.parametrize("outcome", ["success", "failure", "cancel"])
def test_close_batch_retains_shared_models_between_modes_and_releases_after_exit(
    monkeypatch, idle_model_cache, outcome,
):
    configs = {name: SimpleNamespace(market=name, timezone="Asia/Taipei", min_abs_delta=0.001)
               for name in ("first", "second")}
    monkeypatch.setattr(discord_bot, "_postclose_fast_markets", lambda: list(configs))
    monkeypatch.setattr(discord_bot, "_resolve_market", configs.__getitem__)
    monkeypatch.setattr(discord_bot, "_set_scheduler_poll_seconds", lambda *_: None)
    monkeypatch.setattr(discord_bot, "_postclose_scheduler_poll_seconds", lambda _: 0.1)
    monkeypatch.setattr(discord_bot, "_postclose_fast_clock_key", lambda cfg, *_args, **_kw: cfg.market)
    monkeypatch.setattr(discord_bot, "_scheduled_retry_allowed", lambda *_: True)
    monkeypatch.setattr(discord_bot, "_write_postclose_fast_cache_status_best_effort", lambda *_args, **_kw: None)
    monkeypatch.setattr(discord_bot, "_ensure_signal_ready", lambda _: SimpleNamespace())
    monkeypatch.setattr(discord_bot, "_postclose_fast_signal_context", lambda *_args, **_kw: {})
    monkeypatch.setattr(discord_bot, "_log_exception", lambda *_: None)
    monkeypatch.setattr(discord_bot.bot, "_postclose_fast_completed_keys", set())
    monkeypatch.setattr(discord_bot.bot, "_postclose_fast_retry_after", {})
    seen = []

    async def generate(cfg, *_args, **_kwargs):
        # The per-inference mutex is free here, as it is between real modes.
        assert not discord_bot._MODEL_INFERENCE_LOCK.locked()
        assert await asyncio.to_thread(discord_bot._release_offhours_gpu_cache_sync) is False
        seen.append(cfg.market)
        if cfg.market == "first":
            if outcome == "failure":
                raise RuntimeError("one mode failed")
            if outcome == "cancel":
                raise asyncio.CancelledError()
        await asyncio.sleep(0)
        return SimpleNamespace(summary={"signal_id": cfg.market}), "generated"

    monkeypatch.setattr(discord_bot, "_postclose_fast_result", generate)
    if outcome == "cancel":
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(discord_bot.postclose_fast_cache.coro())
    else:
        asyncio.run(discord_bot.postclose_fast_cache.coro())
    assert seen == (["first"] if outcome == "cancel" else ["first", "second"])
    assert discord_bot.bot._postclose_fast_cache_batches == 0
    assert idle_model_cache == []
    assert discord_bot._release_offhours_gpu_cache_sync() is True
    assert idle_model_cache == ["release"]
    if outcome == "failure":
        assert set(discord_bot.bot._postclose_fast_retry_after) == {"first"}
        assert discord_bot.bot._postclose_fast_completed_keys == {"second"}


def test_timed_out_preview_finishes_once_and_remains_cpu_cached(monkeypatch, idle_model_cache):
    monkeypatch.setattr(discord_bot.bot, "_postclose_fast_state_date", "2026-10-15")
    monkeypatch.setattr(discord_bot.bot, "_postclose_fast_cache", {})
    monkeypatch.setattr(discord_bot, "_postclose_fast_timeout_seconds", lambda: 0.01)
    monkeypatch.setattr(discord_bot, "_mark_postclose_fast_preview", lambda _cfg, result, *_a, **_kw: result)
    monkeypatch.setattr(discord_bot, "_enrich_signal_performance_for_discord", lambda _cfg, result, **_kw: result)
    generated = []

    async def exercise():
        finish = asyncio.Event()

        async def generate(*_args, **_kwargs):
            generated.append("inference")
            await finish.wait()
            return SimpleNamespace(summary={"signal_id": "unchanged"}, weights_rows=[{"symbol": "2330"}],
                                   rebalance_rows=[], decision_rows=[], message="raw", output_dir=None)

        monkeypatch.setattr(discord_bot, "_generate_postclose_fast_signal", generate)
        args = (SimpleNamespace(market="cash"), SimpleNamespace(), {"session_date": "2026-10-15"})
        kwargs = dict(price_source="tw", top_n=20, min_abs_delta=0.001,
                      include_unconstrained_raw_scores=False, debug=False)
        with pytest.raises(asyncio.TimeoutError):
            await discord_bot._postclose_fast_result(*args, **kwargs)
        pending = list(discord_bot.bot._postclose_fast_cache_inflight.values())
        assert len(pending) == 1 and not pending[0].done()
        # Caller timeout/cancellation must not evict a shielded live producer.
        assert await asyncio.to_thread(discord_bot._release_offhours_gpu_cache_sync) is False
        finish.set()
        await pending[0]
        await asyncio.sleep(0)
        assert not discord_bot.bot._postclose_fast_cache_inflight
        assert len(discord_bot.bot._postclose_fast_cache) == 1
        result, source = await discord_bot._postclose_fast_result(*args, **kwargs)
        assert source == "memory" and result.summary["signal_id"] == "unchanged"
        assert result.weights_rows == [{"symbol": "2330"}]
        result.weights_rows.clear()
        result2, source2 = await discord_bot._postclose_fast_result(*args, **kwargs)
        assert source2 == "memory" and result2.weights_rows == [{"symbol": "2330"}]

    asyncio.run(exercise())
    assert generated == ["inference"]
    assert discord_bot._release_offhours_gpu_cache_sync() is True
    assert idle_model_cache == ["release"]


def test_offhours_release_rechecks_eligibility_after_acquiring_model_mutex(monkeypatch, idle_model_cache):
    eligibility = iter((True, False))
    monkeypatch.setattr(discord_bot, "_offhours_gpu_cache_release_allowed", lambda: next(eligibility))
    assert discord_bot._release_offhours_gpu_cache_sync() is False
    assert not discord_bot._MODEL_INFERENCE_LOCK.locked()
    assert idle_model_cache == []


@pytest.fixture
def isolated_preopen_scheduler(monkeypatch):
    class PreopenClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 10, 29, 8, 45, tzinfo=tz)

    # These tests exercise scheduler mechanics, not the actual time of day.
    monkeypatch.setattr(discord_bot, "datetime", PreopenClock)
    configs = {name: SimpleNamespace(market=name, timezone="Asia/Taipei", open_time="09:00",
        day_trade_simulation_enabled=True, overnight_simulation_enabled=False)
        for name in ("slow", "fast")}
    keys = {name: f"2026-10-29:{name}:preopen" for name in configs}
    monkeypatch.setattr(discord_bot, "_scheduled_markets", lambda: list(configs))
    monkeypatch.setattr(discord_bot, "_resolve_market", configs.__getitem__)
    monkeypatch.setattr(discord_bot, "_preopen_prepare_key", lambda cfg, _now: keys[cfg.market])
    monkeypatch.setattr(discord_bot.bot, "_preopen_prepare_jobs", {})
    monkeypatch.setattr(discord_bot.bot, "_last_preopen_prepare_keys", set())
    monkeypatch.setattr(discord_bot.bot, "_preopen_retry_after", {})
    monkeypatch.setattr(discord_bot.bot, "_preopen_failure_counts", {})
    monkeypatch.setattr(discord_bot, "_log_exception", lambda *_args: None)
    return keys


async def _wait_for_test_condition(condition, timeout=3.0):
    async def poll():
        while not condition():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(poll(), timeout)


def test_preopen_slow_source_does_not_block_other_mode_or_duplicate_worker(
    monkeypatch, isolated_preopen_scheduler,
):
    release = threading.Event()
    started = threading.Event()
    calls = []

    def prepare(cfg):
        calls.append((cfg.market, "base"))
        if cfg.market == "slow":
            started.set()
            if not release.wait(timeout=5):
                raise TimeoutError("test did not release source")
        return SimpleNamespace(summary={"panel_date": "2026-10-28"})

    def final_arm(cfg):
        calls.append((cfg.market, "final"))
        return SimpleNamespace(summary={"panel_date": "2026-10-28"})

    monkeypatch.setattr(discord_bot, "_prewarm_market_signal_sync", prepare)
    monkeypatch.setattr(discord_bot, "_final_arm_market_signal_sync", final_arm)

    async def exercise():
        try:
            await discord_bot.preopen_prepare.coro()
            await _wait_for_test_condition(lambda: started.is_set())
            await _wait_for_test_condition(lambda: isolated_preopen_scheduler["fast"]
                in discord_bot.bot._last_preopen_prepare_keys)
            assert "slow" in discord_bot.bot._preopen_prepare_jobs
            isolated_preopen_scheduler["slow"] = "2026-10-29:slow:epoch-1:preopen-final-arm"
            await discord_bot.preopen_prepare.coro()
            assert calls.count(("slow", "base")) == 1
            assert ("slow", "final") not in calls
            release.set()
            await _wait_for_test_condition(lambda: "slow" not in discord_bot.bot._preopen_prepare_jobs)
            await discord_bot.preopen_prepare.coro()
            await _wait_for_test_condition(lambda: isolated_preopen_scheduler["slow"]
                in discord_bot.bot._last_preopen_prepare_keys)
            assert calls.count(("slow", "final")) == 1
        finally:
            release.set()

    asyncio.run(exercise())


def test_preopen_failure_is_per_mode_and_preserves_retry(monkeypatch, isolated_preopen_scheduler):
    def prepare(cfg):
        if cfg.market == "slow":
            raise RuntimeError("source unavailable")
        return SimpleNamespace(summary={"panel_date": "2026-10-28"})

    monkeypatch.setattr(discord_bot, "_prewarm_market_signal_sync", prepare)

    async def exercise():
        await discord_bot.preopen_prepare.coro()
        await _wait_for_test_condition(lambda: not discord_bot.bot._preopen_prepare_jobs)
        assert isolated_preopen_scheduler["fast"] in discord_bot.bot._last_preopen_prepare_keys
        assert isolated_preopen_scheduler["slow"] not in discord_bot.bot._last_preopen_prepare_keys
        assert discord_bot.bot._preopen_failure_counts == {isolated_preopen_scheduler["slow"]: 1}
        assert isolated_preopen_scheduler["slow"] in discord_bot.bot._preopen_retry_after

    asyncio.run(exercise())


def test_preopen_cancel_keeps_market_single_flight_until_thread_finishes(
    monkeypatch, isolated_preopen_scheduler,
):
    release = threading.Event()
    started = threading.Event()
    calls = []

    def prepare(cfg):
        calls.append(cfg.market)
        if cfg.market == "slow":
            started.set()
            if not release.wait(timeout=5):
                raise TimeoutError("test did not release source")
        return SimpleNamespace(summary={"panel_date": "2026-10-28"})

    monkeypatch.setattr(discord_bot, "_prewarm_market_signal_sync", prepare)

    async def exercise():
        try:
            await discord_bot.preopen_prepare.coro()
            await _wait_for_test_condition(lambda: started.is_set())
            job = discord_bot.bot._preopen_prepare_jobs["slow"]
            job.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job
            assert discord_bot.bot._preopen_prepare_jobs["slow"] is job
            await discord_bot.preopen_prepare.coro()
            assert calls.count("slow") == 1
            release.set()
            await _wait_for_test_condition(lambda: "slow" not in discord_bot.bot._preopen_prepare_jobs)
        finally:
            release.set()

    asyncio.run(exercise())


def test_preopen_cancel_before_task_starts_releases_slot_for_retry(
    monkeypatch, isolated_preopen_scheduler,
):
    calls = []
    monkeypatch.setattr(discord_bot, "_prewarm_market_signal_sync", lambda cfg:
        calls.append(cfg.market) or SimpleNamespace(summary={"panel_date": "2026-10-28"}))

    async def exercise():
        await discord_bot.preopen_prepare.coro()
        jobs = tuple(discord_bot.bot._preopen_prepare_jobs.values())
        assert len(jobs) == 2
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        await _wait_for_test_condition(lambda: not discord_bot.bot._preopen_prepare_jobs)
        assert calls == []
        await discord_bot.preopen_prepare.coro()
        await _wait_for_test_condition(lambda: not discord_bot.bot._preopen_prepare_jobs)
        assert sorted(calls) == ["fast", "slow"]
        assert set(discord_bot.bot._last_preopen_prepare_keys) == set(isolated_preopen_scheduler.values())

    asyncio.run(exercise())


def test_preopen_waiter_yields_model_lock_at_open_without_blocking_scheduled_catchup(monkeypatch):
    cfg = SimpleNamespace(market="cash", timezone="Asia/Taipei", open_time="09:00",
                          day_trade_simulation_enabled=True)
    observed = [datetime(2026, 10, 29, 8, 59, 59)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return observed[0].replace(tzinfo=tz)

    monkeypatch.setattr(discord_bot, "datetime", Clock)
    started = threading.Event()
    finished = threading.Event()
    outcomes = []

    def waiter():
        discord_bot._PREOPEN_BACKGROUND_CONTEXT.active = True
        started.set()
        try:
            with discord_bot._preopen_model_lock(cfg):
                outcomes.append("incorrectly entered")
        except discord_bot._PreopenBackgroundOpeningPriority:
            outcomes.append("yielded")
        finally:
            discord_bot._PREOPEN_BACKGROUND_CONTEXT.active = False
            finished.set()

    with discord_bot._MODEL_INFERENCE_LOCK:
        thread = threading.Thread(target=waiter)
        thread.start()
        assert started.wait(timeout=2)
        observed[0] = datetime(2026, 10, 29, 9, 0, 0)
        assert finished.wait(timeout=2)
    thread.join(timeout=2)
    assert outcomes == ["yielded"]
    # The actual scheduled path can still perform a necessary cold catch-up.
    with discord_bot._preopen_model_lock(cfg):
        assert discord_bot._MODEL_INFERENCE_LOCK.locked()


def test_background_preopen_admission_yields_only_during_opening_window(monkeypatch, isolated_preopen_scheduler):
    observed = [datetime(2026, 10, 29, 9, 0, 0)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return observed[0].replace(tzinfo=tz)

    monkeypatch.setattr(discord_bot, "datetime", Clock)
    calls = []
    monkeypatch.setattr(discord_bot, "_prewarm_market_signal_sync", lambda cfg:
        calls.append(cfg.market) or SimpleNamespace(summary={"panel_date": "2026-10-28"}))

    async def exercise():
        await discord_bot.preopen_prepare.coro()
        assert not discord_bot.bot._preopen_prepare_jobs
        assert not calls
        observed[0] = datetime(2026, 10, 29, 9, 5, 0)
        await discord_bot.preopen_prepare.coro()
        await _wait_for_test_condition(lambda: not discord_bot.bot._preopen_prepare_jobs)
        assert sorted(calls) == ["fast", "slow"]

    asyncio.run(exercise())
