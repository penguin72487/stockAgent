"""Source-fenced reuse and the single-GPU/independent-CPU handoff contract."""
from concurrent.futures import ThreadPoolExecutor
import ast
import asyncio
from contextlib import contextmanager
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import weakref

import numpy as np
import pytest
import torch

from stockagent.live import signal_engine as signals


@pytest.mark.parametrize("case", ["disabled", "live", "replay", "optional_failure"])
def test_real_postpublication_score_branch_cannot_fail_the_ready_signal(case, monkeypatch, tmp_path):
    from stockagent.live import score_attribution_capture as capture

    # Run the exact deployed admission branch without performing a model
    # forward. This also tests an isolated code overlay against the same proof.
    path = Path(os.getenv("STOCKAGENT_TEST_SCORE_SOURCE", signals.__file__))
    source = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    function = next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name == "generate_live_signal")
    admission, = [n for n in ast.walk(function) if isinstance(n, ast.If)
                  and any(isinstance(v, ast.Constant) and v.value == "STOCKAGENT_TW_SCORE_CAPTURE"
                          for v in ast.walk(n.test))]
    # The runtime is captured before yielding to CPU projection. The optional
    # score handoff now follows a separate publication handoff after the pointer.
    handoffs = [node for node in ast.walk(function) if isinstance(node, ast.FunctionDef)
                and node.name in {"hand_off_publication", "hand_off_score"}]
    assert len(handoffs) == 2
    dispatch, = [n for n in ast.walk(function) if isinstance(n, ast.If)
                 and any(isinstance(v, ast.Constant) and v.value == "counterfactual_signal_regeneration"
                         for v in ast.walk(n.test))
                 and any(isinstance(v, ast.Call) and isinstance(v.func, ast.Name)
                         and v.func.id == "hand_off_score" for v in ast.walk(n))]
    output = tmp_path / "latest_signal.json"
    output.write_text("original immutable pointer")
    result = SimpleNamespace(summary={"execution_pointer_written_at": "original-clock", "live_latency": {},
                                      "counterfactual_signal_regeneration": case == "replay"})
    calls = []

    def schedule(**fields):
        assert fields["phase"] == "opening" and fields["summary"] is result.summary
        calls.append(fields)
        if case == "optional_failure":
            raise NameError("future optional implementation was not loaded")
        return True

    monkeypatch.setenv("STOCKAGENT_TW_SCORE_CAPTURE", "0" if case == "disabled" else "1")
    monkeypatch.setattr(capture, "schedule_score_capture", schedule)
    state = {"__name__": "score_capture_fixture", "__package__": "stockagent.live", "__file__": str(path),
             "write": True, "publish_latest": True, "day_trade_live_session": True,
             "_counterfactual_official_open_session": False, "_capture_close_reference": False,
             "score_runtime": None, "score_summary": result.summary,
             "write_spans": {"head": {"opening_version_retained": True}},
             "os": os, "time": time, "Path": Path, "torch": torch, "execution_mode": "tw_day_trade",
             "result": result, "execution_preview_only": True, "published_score_field": "score_logits",
             "publication_path": output, "_prepared_preopen_reference": False, "_futures_preopen_cut": None,
             "result_path": tmp_path, "x_np": np.zeros((1, 1, 1)), "mask_np": np.ones(1, dtype=bool),
             "panel": SimpleNamespace(symbols=["2330"], feature_names=["test"], dates=["2026-11-24"]),
             "panel_idx": 0, "config": SimpleNamespace(training=SimpleNamespace(lookback=1),
                                                        environment=SimpleNamespace(device="cpu")),
             "source_code_for_score": (), "config_path": path, "checkpoint": path,
             "checkpoint_cache_key": "checkpoint", "runtime_device": "cpu", "amp_dtype": None}
    block = ast.Module(body=[admission, *handoffs, dispatch], type_ignores=[])
    exec(compile(block, str(path), "exec"), state)
    assert output.read_text() == "original immutable pointer"
    assert result.summary["execution_pointer_written_at"] == "original-clock"
    assert len(calls) == int(case in ("live", "optional_failure"))
    diagnostic = result.summary["live_latency"].get("score_capture_enqueue")
    if case == "live":
        assert diagnostic["admitted"] is True and diagnostic["post_pointer_wall_ms"] >= 0
    elif case == "optional_failure":
        assert diagnostic == {"admitted": False, "phase": "opening", "error_type": "NameError"}
    else:
        assert diagnostic is None


def test_cpu_boundary_keeps_synchronous_api_and_single_use_handoff():
    events = []

    @signals._cpu_projection_boundary
    def run():
        events.append("GPU")
        yield "cpu_projection_ready_v1"
        events.append("CPU")
        return "complete"

    assert run() == "complete"
    assert events == ["GPU", "CPU"]
    events.clear()
    projection = run(_defer_cpu_projection=True)
    assert events == ["GPU"]
    released = []
    projection.retain_owner(lambda: released.append(True))
    with ThreadPoolExecutor(max_workers=1) as executor:
        assert executor.submit(projection.finish).result(timeout=2) == "complete"
    assert events == ["GPU", "CPU"] and released == [True]
    with pytest.raises(RuntimeError, match="consumed"):
        projection.finish()
    assert released == [True]


@pytest.mark.parametrize("failure", ["forward", "projection", "extra_boundary"])
def test_cpu_failure_never_leaks_or_resumes_owner(failure):
    @signals._cpu_projection_boundary
    def run():
        if failure == "forward":
            raise ValueError("forward failed")
        yield "cpu_projection_ready_v1"
        if failure == "projection":
            raise ValueError("projection failed")
        yield "not allowed"

    if failure == "forward":
        with pytest.raises(ValueError, match="forward failed"):
            run(_defer_cpu_projection=True)
        return
    projection = run(_defer_cpu_projection=True)
    released = []
    projection.retain_owner(lambda: released.append(True))
    with pytest.raises((ValueError, RuntimeError)):
        projection.finish()
    assert released == [True]
    with pytest.raises(RuntimeError, match="consumed"):
        projection.finish()


def test_cpu_boundary_copies_all_aux_without_dtype_or_axis_change():
    weights = torch.tensor([[1., -0., float("nan")]], dtype=torch.float64)
    aux = torch.arange(30, dtype=torch.float16).reshape(1, 3, 2, 5)
    original = {"weights": weights, "aux": ({"brackets": aux}, [None, "metadata", 2])}
    copied = signals._materialize_live_output_cpu(original)
    for before, after in [(weights, copied["weights"]), (aux, copied["aux"][0]["brackets"])]:
        assert before.dtype == after.dtype and before.shape == after.shape
        assert before.data_ptr() != after.data_ptr()
        torch.testing.assert_close(before, after, rtol=0, atol=0, equal_nan=True)
    assert np.signbit(copied["weights"].numpy()[0, 1])
    weights.zero_()
    assert copied["weights"][0, 0] == 1.
    with pytest.raises(TypeError, match="unsupported"):
        signals._materialize_live_output_cpu(object())


def test_dense_forward_reuses_values_only_for_same_base_gap_mask_and_model(monkeypatch):
    source = np.zeros((2, 2, 1), dtype=np.float32)
    base = source.copy()
    base.flags.writeable = False
    monkeypatch.setattr(signals, "_LIVE_MODEL_INPUT_CACHE", {"admitted": (weakref.ref(source), base)})
    model = torch.nn.Linear(1, 1, bias=False).eval()
    mask = np.array([True, True])
    calls = []

    def run(gaps):
        values = np.array(gaps, dtype=np.float32)
        values.flags.writeable = False
        window = signals.DenseOpeningWindow(base, 0, values)
        telemetry = {}
        def forward(selected):
            calls.append(True)
            return torch.from_numpy((window.values * selected).copy()).unsqueeze(0)
        value = signals._reuse_resident_forward(
            model, window, mask, torch.device("cpu"), None, forward, telemetry)
        return value, telemetry

    first, initial = run([0.01, -0.02])
    replay, unchanged = run([0.01, -0.02])
    assert initial["hit"] is False and unchanged["hit"] is True
    assert unchanged["input_kind"] == "dense"
    assert len(calls) == 1 and first.data_ptr() != replay.data_ptr()
    torch.testing.assert_close(first, replay, atol=0, rtol=0)
    first.fill_(99)
    torch.testing.assert_close(replay, torch.tensor([[0.01, -0.02]]), atol=0, rtol=0)
    _, new_price = run([0.01, 0.03])
    mask[0] = False
    _, new_mask = run([0.01, 0.03])
    with torch.no_grad():
        model.weight.add_(1)
    _, new_checkpoint_state = run([0.01, 0.03])
    assert all(attempt["hit"] is False for attempt in (new_price, new_mask, new_checkpoint_state))
    assert len(calls) == 4
    base.flags.writeable = True
    _, not_immutable = run([0.01, 0.03])
    assert not not_immutable and len(calls) == 5


@pytest.fixture
def capsule_case(monkeypatch):
    from stockagent.live import completed_inference_cache
    monkeypatch.setattr(completed_inference_cache, "configuration_identity", lambda cfg: cfg.identity)
    config = SimpleNamespace(identity="config-v1", data=SimpleNamespace(
        parquet_root="source-root", factorized_feature_manifest=None))
    panel = SimpleNamespace(symbols=["2330", "0050"], feature_names=["a", "b"],
        dates=np.array(["2026-11-12"], dtype="datetime64[D]"))
    monkeypatch.setattr(signals, "live_panel_cache_epoch", lambda: 42)
    monkeypatch.setattr(signals, "_live_panel_cache_key", lambda *a, **kw: "source-v1")
    leases = []

    @contextmanager
    def guard(*args, **kwargs):
        leases.append("enter")
        try:
            yield "current OS lease"
        finally:
            leases.append("exit")

    monkeypatch.setattr(signals, "live_tw_public_source_read_guard", guard)
    capsule = signals.PreparedLiveInputCapsule(panel=panel, configuration="config-v1",
        checkpoint_key="checkpoint-v1", panel_end_date=None, axes=signals._live_input_axes(panel),
        epoch=42, base_cache_key="source-v1", panel_kwargs={}, tail_rows=48,
        factorized_members=None)
    return config, panel, capsule, leases


def test_capsule_fresh_fence_ends_before_gpu_or_provider_wait(capsule_case):
    config, panel, capsule, leases = capsule_case
    assert signals._reuse_prepared_live_input(capsule, config=config,
        checkpoint_key="checkpoint-v1", panel_end_date=None) is panel
    assert leases == ["enter", "exit"]


@pytest.mark.parametrize("factorized", [False, True])
@pytest.mark.parametrize("stale", [False, True])
def test_preopen_reference_checks_the_same_checkpoint_used_for_capsule_lookup(
    capsule_case, monkeypatch, tmp_path, factorized, stale,
):
    from stockagent.live import tw_day_trade_daily_references as references

    config, panel, capsule, leases = capsule_case
    config.trading = SimpleNamespace(execution_mode="tw_day_trade", frequency="daily")
    config.training = SimpleNamespace(strict_no_fallback=True, non_blocking_transfer=False)
    config.environment = SimpleNamespace(device="cpu", amp_dtype="float32")
    config.runner = SimpleNamespace(output_dir=tmp_path)
    monkeypatch.setattr(references, "preopen_window", lambda _now: True)
    day = "2026-11-12"
    if factorized:
        manifest = tmp_path / "factorized.json"
        manifest.touch()
        config.data.factorized_feature_manifest = str(manifest)
        signature = ("factorized-v1",)
        monkeypatch.setattr(signals, "_factorized_member_signatures", lambda *_a: signature)
        capsule = replace(capsule, factorized_members=hashlib.sha256(repr(signature).encode()).hexdigest())
    if stale:
        capsule = replace(capsule, checkpoint_key="different-checkpoint")
    checkpoint = tmp_path / "model.pt"
    cfg_path = tmp_path / "config.yaml"
    key = "checkpoint-v1"
    monkeypatch.setattr(signals, "load_config", lambda *_a, **_kw: config)
    monkeypatch.setattr(signals, "require_live_feature_source", lambda *_a: None)
    monkeypatch.setattr(signals, "configure_inference_runtime", lambda *_a: None)
    monkeypatch.setattr(signals, "loaded_implementation_identity", lambda: None)
    monkeypatch.setattr(signals, "_resolve_checkpoint", lambda *_a: (11, checkpoint))
    monkeypatch.setattr(signals, "resolve_device", lambda *_a: torch.device("cpu"))
    monkeypatch.setattr(signals, "resolve_amp_dtype", lambda *_a: None)
    monkeypatch.setattr(signals, "_checkpoint_cache_key", lambda *_a: key)
    monkeypatch.setattr(signals, "_cached_checkpoint", lambda *_a: ({"model_state_dict": {}}, key, True))
    monkeypatch.setattr(signals, "_LIVE_CHECKPOINT_CACHE", {key: object()})
    monkeypatch.setattr(signals, "_LIVE_PREPARED_INPUTS", {
        signals._prepared_input_key(cfg_path, key, None): capsule,
    })
    monkeypatch.setattr(signals, "_build_panel", lambda *_a, **_kw: pytest.fail("unexpected cold build"))
    monkeypatch.setattr(signals, "_cached_aligned_panel", lambda *_a, **_kw: pytest.fail("unexpected realignment"))

    class ReusedPanel(Exception):
        pass

    def validate_selected_panel(selected, *_args, **_kwargs):
        assert selected is panel
        raise ReusedPanel

    monkeypatch.setattr(signals, "_cached_inference_checkpoint_manifest", validate_selected_panel)
    expected = references.PreparedReferencePending if stale else ReusedPanel
    with pytest.raises(expected):
        signals.generate_live_signal(config_path=cfg_path, panel_date=day, write=False,
                                     publish_latest=False, _prepared_preopen_reference=True)
    assert leases == ([] if stale else ["enter", "exit"])


@pytest.mark.parametrize("changed", ["config", "checkpoint", "date", "epoch", "symbols", "features", "calendar", "source", "factorized"])
def test_capsule_rejects_each_changed_generation_or_ordered_axis(capsule_case, monkeypatch, changed):
    config, panel, capsule, _ = capsule_case
    if changed == "config":
        config.identity = "changed"
    elif changed == "checkpoint":
        capsule = replace(capsule, checkpoint_key="changed")
    elif changed == "date":
        capsule = replace(capsule, panel_end_date="2026-11-13")
    elif changed == "epoch":
        capsule = replace(capsule, epoch=41)
    elif changed == "symbols":
        panel.symbols.reverse()
    elif changed == "features":
        panel.feature_names.reverse()
    elif changed == "calendar":
        panel.dates[0] = np.datetime64("2026-11-13")
    elif changed == "source":
        monkeypatch.setattr(signals, "_live_panel_cache_key", lambda *a, **kw: "changed")
    elif changed == "factorized":
        capsule = replace(capsule, factorized_members="unmatched-generation")
    assert signals._reuse_prepared_live_input(capsule, config=config,
        checkpoint_key="checkpoint-v1", panel_end_date=None) is None


def test_cpu_mode_owner_blocks_only_its_own_next_revision(monkeypatch):
    from services.discord_bot import bot
    entered = threading.Event()
    monkeypatch.setattr(bot, "_SIGNAL_MODE_LOCKS", {})

    @signals._cpu_projection_boundary
    def run(*, market, _defer_cpu_projection=True):
        yield "cpu_projection_ready_v1"
        return market

    monkeypatch.setattr(bot, "_run_market_signal_model_owned", lambda **kw: run(**kw, _defer_cpu_projection=True))
    first = bot._run_market_signal_sync(market="A")
    with ThreadPoolExecutor(max_workers=2) as pool:
        def next_revision():
            entered.set()
            return bot._run_market_signal_sync(market="A")
        future = pool.submit(next_revision)
        assert entered.wait(1)
        other = pool.submit(bot._run_market_signal_sync, market="B").result(timeout=2)
        assert not future.done()
        assert other.finish() == "B"
        assert first.finish() == "A"
        assert future.result(timeout=2).finish() == "A"
    assert not any(lock.locked() for lock in bot._SIGNAL_MODE_LOCKS.values())


def test_late_cpu_progress_cannot_renew_another_modes_watchdog(monkeypatch):
    from services.discord_bot import bot
    stage = {"phase": "cpu_projection"}
    monkeypatch.setattr(bot.bot, "_opening_input_stages", {"A": stage})
    monkeypatch.setattr(bot.bot, "_opening_attempt_market", "B")
    monkeypatch.setattr(bot.bot, "_opening_attempt_started_monotonic", 1.)
    monkeypatch.setattr(bot.bot, "_opening_attempt_last_progress_monotonic", 2.)
    bot._touch_opening_attempt_progress("A completed rows", market="A")
    assert stage["last_progress"] == "A completed rows"
    assert bot.bot._opening_attempt_last_progress_monotonic == 2.


@pytest.mark.parametrize("fails", [False, True])
def test_source_epoch_transfers_only_from_admitted_gpu_to_cpu(capsule_case, fails):
    config, _panel, capsule, leases = capsule_case
    quote = SimpleNamespace(prepared_input=capsule, request_template={
        "parquet_root": config.data.parquet_root,
        "opening_model_reference_policy": signals.OPENING_PROVISIONAL_REFERENCE_POLICY})

    @signals._cpu_projection_boundary
    def run(**_kwargs):
        yield "cpu_projection_ready_v1"
        if fails:
            raise ValueError("CPU failure")
        return "published"

    projection = run(_defer_cpu_projection=True, _prefetched_quote=quote)
    assert leases == ["enter"]
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(projection.finish)
        if fails:
            with pytest.raises(ValueError, match="CPU failure"):
                future.result(timeout=2)
        else:
            assert future.result(timeout=2) == "published"
    assert leases == ["enter", "exit"]


def test_failed_forward_releases_source_epoch(capsule_case):
    config, _panel, capsule, leases = capsule_case
    quote = SimpleNamespace(prepared_input=capsule, request_template={
        "parquet_root": config.data.parquet_root,
        "opening_model_reference_policy": signals.OPENING_PROVISIONAL_REFERENCE_POLICY})

    @signals._cpu_projection_boundary
    def run(**_kwargs):
        raise ValueError("forward failed")
        yield

    with pytest.raises(ValueError, match="forward failed"):
        run(_defer_cpu_projection=True, _prefetched_quote=quote)
    assert leases == ["enter", "exit"]


def test_invalid_arguments_release_epoch_with_a_retained_traceback(capsule_case):
    config, _panel, capsule, leases = capsule_case
    quote = SimpleNamespace(prepared_input=capsule, request_template={
        "parquet_root": config.data.parquet_root,
        "opening_model_reference_policy": signals.OPENING_PROVISIONAL_REFERENCE_POLICY})
    @signals._cpu_projection_boundary
    def run(*, _prefetched_quote):
        yield "cpu_projection_ready_v1"
    retained = []
    try:
        run(_defer_cpu_projection=True, _prefetched_quote=quote, unsupported=True)
    except TypeError as exc:
        retained.append(exc)
    assert retained and leases == ["enter", "exit"]


def test_transferred_os_epoch_shares_only_real_overlapping_leases(tmp_path):
    from stockagent.live.tw_public_source_guard import live_tw_public_source_read_guard
    source = tmp_path / "source"
    parquet = source / "stock"
    parquet.mkdir(parents=True)
    (source / "twse_daily_ohlcv.parquet").write_bytes(b"test marker")
    (tmp_path / ".locks").mkdir()
    capsule = signals.PreparedLiveInputCapsule(panel=object(), configuration="cfg",
        checkpoint_key="checkpoint", panel_end_date=None, axes="axes", epoch=0,
        base_cache_key="source", panel_kwargs={}, tail_rows=48, factorized_members=None)
    quote = SimpleNamespace(prepared_input=capsule, request_template={"parquet_root": str(parquet),
        "opening_model_reference_policy": signals.OPENING_PROVISIONAL_REFERENCE_POLICY})
    scans = []
    def scan():
        scans.append(True)
        return len(scans)

    @signals._cpu_projection_boundary
    def run(**_kwargs):
        with live_tw_public_source_read_guard(parquet, share_generation=True) as epoch:
            assert epoch.get("members", scan) == 1
        yield "cpu_projection_ready_v1"
        return "published"

    projection = run(_defer_cpu_projection=True, _prefetched_quote=quote)
    with live_tw_public_source_read_guard(parquet, share_generation=True) as overlapping:
        assert overlapping.get("members", scan) == 1
    with ThreadPoolExecutor(max_workers=1) as executor:
        assert executor.submit(projection.finish).result(timeout=2) == "published"
    with live_tw_public_source_read_guard(parquet, share_generation=True) as later:
        assert later.get("members", scan) == 2
    assert len(scans) == 2


@pytest.mark.parametrize("cpu_failure", [False, True])
def test_scheduled_batch_dispatches_next_gpu_before_cpu_and_retains_failure_receipt(monkeypatch, cpu_failure):
    from services.discord_bot import bot as module
    bot = module.bot
    cfgs = {name: SimpleNamespace(market=name, timezone="Asia/Taipei", open_time="09:00",
        day_trade_simulation_enabled=True, overnight_simulation_enabled=False) for name in ("A", "B")}
    for name in ("_last_scheduled_keys", "_scheduled_error_notice_keys", "_opening_restored_clock_keys"):
        monkeypatch.setattr(bot, name, set())
    for name in ("_scheduled_retry_after", "_scheduled_failure_counts", "_opening_first_observed_at",
                 "_scheduled_input_jobs", "_opening_input_stages"):
        monkeypatch.setattr(bot, name, {})
    monkeypatch.setattr(module, "_scheduled_markets", lambda: list(cfgs))
    monkeypatch.setattr(module, "_resolve_market", cfgs.__getitem__)
    monkeypatch.setattr(module, "_preopen_readiness_payload", lambda: {})
    monkeypatch.setattr(module, "_preopen_market_symbol_count", lambda *a, **kw: 1)
    monkeypatch.setattr(module, "_scheduled_market_session_day", lambda *a: (True, "fixture"))
    monkeypatch.setattr(module, "_scheduled_signal_key", lambda cfg, now: cfg.market)
    monkeypatch.setattr(module, "_day_trade_schedule_state", lambda *a: "retry")
    monkeypatch.setattr(module, "_scheduled_retry_allowed", lambda *a: True)
    monkeypatch.setattr(module, "_scheduled_signal_requires_preopen_catch_up", lambda *a: False)
    monkeypatch.setattr(module, "_set_scheduler_poll_seconds", lambda *a: None)
    monkeypatch.setattr(module, "_scheduler_poll_seconds", lambda *a, **kw: 1)
    monkeypatch.setattr(module, "_scheduled_input_poll_jobs", lambda due: (due, {}))
    monkeypatch.setattr(module, "_preopen_market_final_armed_for_session", lambda *a: True)
    monkeypatch.setattr(module, "notify_systemd", lambda *a: None)
    monkeypatch.setattr(module, "_log_exception", lambda *a: None)
    events, receipts, delivered, errors = [], [], [], []
    second_forward = threading.Event()

    @signals._cpu_projection_boundary
    def signal(market):
        events.append("GPU:" + market)
        if market == "B":
            second_forward.set()
        yield "cpu_projection_ready_v1"
        if market == "A":
            assert second_forward.wait(2), "next GPU was blocked by CPU projection"
        if market == "B" and cpu_failure:
            raise RuntimeError("CPU failed before publication")
        events.append("published:" + market)
        return SimpleNamespace(summary={"market": market})

    async def infer(**kwargs):
        assert kwargs["_defer_cpu_projection"] is True
        return signal(kwargs["market"], _defer_cpu_projection=True)

    async def prepare(_cfg):
        return ("tw", "ready", False), None, 0.

    monkeypatch.setattr(module, "_run_market_signal", infer)
    monkeypatch.setattr(module, "_prepare_scheduled_signal", prepare)
    monkeypatch.setattr(module, "_opening_signal_latency_record", lambda **kw: {
        "market": kw["cfg"].market, "result": kw["result"], "error": kw["error"]})
    monkeypatch.setattr(module, "_record_opening_signal_latency", receipts.append)
    monkeypatch.setattr(module, "_enqueue_scheduled_results", lambda rows, messages: (
        delivered.extend(row[0].market for row in rows), errors.extend(messages)))
    asyncio.run(module.scheduled_signal.coro())
    assert events.index("GPU:B") < events.index("published:A")
    assert delivered == (["A"] if cpu_failure else ["A", "B"])
    assert len(receipts) == 2
    assert bool(next(row for row in receipts if row["market"] == "B")["error"]) == cpu_failure
    assert bool(errors) == cpu_failure
    assert not bot._opening_input_stages and bot._opening_attempt_started_monotonic is None
