"""Recovery, data fencing and ownership tests for the daily reference stages."""
from contextlib import contextmanager
from datetime import date, datetime
import importlib
import json
from types import SimpleNamespace

import pytest

from stockagent.live.tw_day_trade_daily_references import (
    REFERENCE_HEADS, PreparedReferenceInputPending, ReferenceGeneration, TAIPEI,
    publish_reference, read_committed_reference,
)


DAY, PREVIOUS = "2026-11-18", "2026-11-17"
TICK = datetime.fromisoformat(DAY + "T08:32:10+08:00")


def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))


def candidate(root, market, name, *, ready=TICK, price_day=PREVIOUS, **summary_changes):
    parent = root / name
    now = ready.isoformat()
    summary = {
        "market": market, "signal_id": name, "asof_date": now,
        "execution_mode": "tw_day_trade", "day_trade_model_observation": "session_open",
        "execution_preview_only": True, "price_source": "panel_close", "price_data_date": price_day,
        "signal_price_contract": {"opening_execution_eligible": False},
        "signal_started_at": now, "signal_ready_at": now, "artifact_published_at": now,
        **summary_changes,
    }
    write(parent / "summary.json", summary)
    write(parent / "execution_weights.json", {"schema_version": 1, "market": market,
        "signal_id": name, "rows": [{"symbol": "2330", "target_weight": 0.3}]})
    return parent / "summary.json"


def test_close_generation_never_consumes_a_provisional_or_opening_result(tmp_path):
    generation = ReferenceGeneration("close", PREVIOUS, PREVIOUS, "c" * 64, PREVIOUS + "T14:00:00+08:00")
    official_time = datetime.fromisoformat(PREVIOUS + "T14:01:00+08:00")
    official = candidate(tmp_path, "m", "official", ready=official_time)
    assert publish_reference(tmp_path, market="m", generation=generation,
                             summary_path=official, observed_at=official_time)
    for damage in ({"postclose_fast_preview": True}, {"signal_price_contract": {"opening_execution_eligible": True}},
                   {"price_data_date": DAY}, {"signal_started_at": PREVIOUS + "T13:50:00+08:00"}):
        wrong = candidate(tmp_path, "m", "wrong", ready=official_time, **damage)
        with pytest.raises(ValueError):
            publish_reference(tmp_path, market="m", generation=generation,
                              summary_path=wrong, observed_at=official_time)
    assert read_committed_reference(tmp_path, market="m", phase="close")[1] == official
    assert not (tmp_path / "latest_signal.json").exists()


def test_0830_only_admits_matching_live_source_and_actual_acceptance(tmp_path, monkeypatch):
    from scripts import run_tw_public_0830_check as gate

    sources = tmp_path / "authority" / "stocks"
    sources.mkdir(parents=True)
    config = tmp_path / "configs" / "model.yaml"
    config.parent.mkdir()
    config.write_text("selected inference config")
    expected_sources = sorted(gate._accepted_source_names())
    event = {"status": "ok", "coverage_complete": True, "blocking_unapplied_event_count": 0,
             "failed_probe_count": 0, "updated_at_taipei": TICK.isoformat(),
             "registry": [{"dataset": name} for name in expected_sources],
             "datasets": {name: {"applied_version": "original", "observed_version": "original"}
                          for name in expected_sources}}
    for key in ("registered_dataset_count", "monitored_dataset_count", "observed_dataset_count"):
        event[key] = len(expected_sources)
    owner = tmp_path / "artifacts/data_refresh/tw_public"
    write(owner / "events/latest.json", event)
    dependency = {"sha256": "audit-proof", "receipts": [{"path": str(config)}]}
    monkeypatch.setattr(gate, "_accepted_live_dependency_sha", lambda *_: "audit-proof")
    flags = dict.fromkeys(("subprocess_ok", "live_root_receipt_fresh", "live_root_status_ok", "live_root_verified",
        "coverage_complete", "same_session_eligibility", "all_156_sources", "source_event_monitor",
        "strict_model_safety_audit"), True)
    flags.update(runtime_materialization_required=False, runtime_materialized_snapshot=False)
    certificate = {"schema_version": 3, "status": "ok", "expected_latest_date": PREVIOUS,
        "started_at_taipei": DAY + "T08:19:00+08:00", "completed_at_taipei": DAY + "T08:31:00+08:00",
        "live_runtime": {"authority": "catalog_mutable_live_root", "active_target": str(sources.parent)},
        "derived_data_status_final": {"current": True}, "audit": {"model_safe": True},
        "acceptance": flags, "final_audit_dependency_state": dependency, "event_monitor": event}
    # A retry failure does not erase the last accepted same-generation receipt.
    write(owner / "0830/latest.json", {"status": "failed"})

    def admission(**kw):
        return gate.accepted_preopen_reference(**({"repo_root": tmp_path, "parquet_root": sources,
            "session_date": DAY, "expected_latest": PREVIOUS, "observed": TICK} | kw))

    assert admission() is None
    write(owner / "0830/accepted.json", certificate)
    proof = admission()
    assert proof.phase == "preopen" and proof.price_date == PREVIOUS
    assert admission(expected_latest="2026-11-16") is None
    assert admission(parquet_root=tmp_path / "other/stocks") is None
    changed = json.loads(json.dumps(event))
    changed["datasets"][expected_sources[0]]["applied_version"] = "revision"
    write(owner / "events/latest.json", changed)
    assert admission() is None
    write(owner / "events/latest.json", event)
    assert admission() == proof
    monkeypatch.setattr(gate, "_accepted_live_dependency_sha", lambda *_: "different-audit")
    assert admission() is None


@pytest.mark.parametrize("repair_outcome", ["ready", "source_changed", "window_closed", "two_pending"])
def test_preopen_scheduler_retries_incomplete_modes_and_fences_changed_source(
    tmp_path, monkeypatch, repair_outcome,
):
    from scripts import run_tw_public_0830_check as gate
    from stockagent.live import market_status, signal_engine
    from stockagent.live.opening_execution_latency import ModelInferenceAdmission

    bot = importlib.import_module("services.discord_bot.bot")
    observed = [TICK]

    class Frozen(datetime):
        @classmethod
        def now(cls, zone=TAIPEI):
            return observed[0].astimezone(zone)

    monkeypatch.setattr(bot, "datetime", Frozen)
    monkeypatch.setattr(bot, "ROOT", tmp_path)
    monkeypatch.setattr(bot, "_scheduled_markets", lambda: ["a", "b"])
    monkeypatch.setattr(bot, "_resolve_market", lambda market: SimpleNamespace(
        market=market, config_path=market, day_trade_simulation_enabled=True,
        signal_kwargs=lambda **overrides: {"market": market, **overrides}))
    monkeypatch.setattr(bot, "_effective_market_config", lambda cfg: cfg)
    monkeypatch.setattr(bot, "_reference_root", lambda cfg: tmp_path / cfg.market)
    monkeypatch.setattr(bot, "load_config_cached", lambda market: SimpleNamespace(data=SimpleNamespace(
        parquet_root=tmp_path / "stocks", factorized_feature_manifest="manifest" if market == "a" else None)))
    monkeypatch.setattr(bot, "_preopen_reference_mode_generation", lambda _cfg, _exp, source: source)
    monkeypatch.setattr(bot, "_MODEL_INFERENCE_LOCK", ModelInferenceAdmission())
    calendar = [None]
    monkeypatch.setattr(market_status, "tw_stock_preopen_session_pair", lambda *_a, **_k: calendar[0])
    sources = [None]
    version = ReferenceGeneration("preopen", DAY, PREVIOUS, "a" * 64, DAY + "T08:31:00+08:00")
    next_version = ReferenceGeneration("preopen", DAY, PREVIOUS, "b" * 64, DAY + "T08:32:00+08:00")
    monkeypatch.setattr(gate, "accepted_preopen_reference", lambda **kw: sources[0])
    attempts, failures = [], []
    monkeypatch.setattr(bot, "_log_exception", lambda context, exc: failures.append(context))
    fail = ["a"]
    change_during_read = [False]
    stale_inputs, repaired, leases = set(), [], []

    @contextmanager
    def guard(*args, **kwargs):
        leases.append(args[0])
        try:
            yield
        finally:
            leases.pop()

    def prepare(**kwargs):
        market = kwargs["market"]
        assert kwargs["panel_date"] == PREVIOUS and kwargs["publish_latest"] is False
        assert not leases and not bot._MODEL_INFERENCE_LOCK.locked()
        assert attempts[-1] == "b"
        repaired.append(market)
        stale_inputs.remove(market)
        if repair_outcome == "source_changed":
            sources[0] = None
        if repair_outcome == "window_closed":
            observed[0] = TICK.replace(minute=42)

    monkeypatch.setattr(bot, "live_tw_public_source_read_guard", guard)
    monkeypatch.setattr(signal_engine, "prepare_preopen_reference_inputs", prepare)

    def infer(**kwargs):
        market = kwargs["market"]
        attempts.append(market)
        assert kwargs["price_source"] == "panel" and kwargs["panel_date"] == PREVIOUS
        assert kwargs["publish_latest"] is False and kwargs["_prepared_preopen_reference"] is True
        assert bot._MODEL_INFERENCE_LOCK.locked()
        if market in fail:
            raise RuntimeError("one model failed")
        if market in stale_inputs:
            raise PreparedReferenceInputPending("stale generation")

        def finish():
            assert not bot._MODEL_INFERENCE_LOCK.locked()
            path = candidate(tmp_path / market, market, "reference-" + str(len(attempts)), ready=observed[0])
            if change_during_read[0]:
                sources[0] = None
            return signal_engine.LiveSignalResult({}, [], [], [], "", str(path.parent))

        return SimpleNamespace(finish=finish)

    monkeypatch.setattr(bot, "generate_live_signal", infer)
    run = bot._run_preopen_reference_signals_sync
    assert run() == 4.0
    progress = json.loads((tmp_path / "artifacts/discord_bot/reference_progress" / DAY / "preopen.json").read_bytes())
    assert {k: v["state"] for k, v in progress["modes"].items()} == {
        "a": "calendar_unverified", "b": "calendar_unverified"}
    assert not attempts and not list(tmp_path.rglob("latest_signal.json"))
    calendar[0] = date.fromisoformat(DAY), date.fromisoformat(PREVIOUS)
    run()
    assert attempts == []  # downloads alone are insufficient
    sources[0] = version
    run()
    assert attempts == ["a", "b"]
    assert failures == ["preopen_reference:a"]
    assert (tmp_path / "b" / REFERENCE_HEADS["preopen"]).is_file()
    fail.clear()
    run()
    assert attempts == ["a", "b", "a"]  # persisted b is not recomputed
    sources[0], change_during_read[0] = next_version, True
    observed[0] = TICK.replace(minute=33)
    run()
    for market in ("a", "b"):
        assert read_committed_reference(tmp_path / market, market=market, phase="preopen")[0] == version
        assert not (tmp_path / market / "latest_signal.json").exists()
    observed[0] = TICK.replace(minute=44)
    before = list(attempts)
    run()
    assert attempts == before
    # The first valid mode commits without waiting on a slow attachment for a.
    observed[0] = TICK.replace(minute=34)
    sources[0], change_during_read[0] = next_version, False
    stale_inputs.add("a")
    if repair_outcome == "two_pending":
        stale_inputs.add("b")
    run()
    assert repaired == (["b", "a"] if repair_outcome == "two_pending" else ["a"])
    assert attempts[len(before):] == {
        "ready": ["a", "b", "a"], "two_pending": ["a", "b", "b", "a"],
        "source_changed": ["a", "b"], "window_closed": ["a", "b"],
    }[repair_outcome]
    assert read_committed_reference(tmp_path / "a", market="a", phase="preopen")[0] == (
        next_version if repair_outcome in {"ready", "two_pending"} else version)
    assert read_committed_reference(tmp_path / "b", market="b", phase="preopen")[0] == next_version
    assert not (tmp_path / "a" / "latest_signal.json").exists()
    if repair_outcome == "two_pending":
        status = json.loads((tmp_path / "artifacts/discord_bot/reference_progress" / DAY / "preopen.json").read_bytes())
        for row in status["modes"].values():
            assert row["state"] == "published"
            assert set(row["timing_ms"]) == {"owner_wait", "owner_after_admission", "cpu_finalize", "source_fence_and_publish"}
            assert all(value >= 0. for value in row["timing_ms"].values())


def test_futures_reference_never_repairs_cold_modes_or_writes_the_cash_opening_head(tmp_path, monkeypatch):
    from datetime import date
    from scripts import run_tw_public_0830_check as gate
    from stockagent.live import signal_engine
    from stockagent.live.opening_execution_latency import ModelInferenceAdmission
    from stockagent.live.tw_day_trade_futures_preview import (
        CONTRACT, DailyAnchor, FirstPrintCapture, Subscription,
    )

    bot = importlib.import_module("services.discord_bot.bot")
    session, previous = date.fromisoformat(DAY), date.fromisoformat(PREVIOUS)
    times = [TICK.replace(minute=45, second=10)]
    capture = FirstPrintCapture(session=session, previous=previous)
    capture.arm(Subscription("2330", "CDF", "202612", "CDFL6", DailyAnchor(100., 99., 12, "a" * 64)),
                TICK.replace(minute=40))
    capture.on_tick(SimpleNamespace(code="CDFL6", datetime=times[0].replace(second=0), simtrade=False,
                                    volume=1, total_volume=1, open=104., close=104.),
                    received_at=times[0].replace(second=1))
    cut = capture.seal(times[0])

    class Frozen(datetime):
        @classmethod
        def now(cls, zone=TAIPEI):
            return times[0].astimezone(zone)

    @contextmanager
    def guard(*args, **kwargs):
        yield

    monkeypatch.setattr(bot, "datetime", Frozen)
    monkeypatch.setattr(bot, "_reference_session_pair", lambda _: (DAY, PREVIOUS))
    monkeypatch.setattr(bot, "_scheduled_markets", lambda: ["cold", "hot"])
    monkeypatch.setattr(bot, "_resolve_market", lambda market: SimpleNamespace(
        market=market, config_path=market, day_trade_simulation_enabled=True,
        signal_kwargs=lambda **overrides: {"market": market, **overrides}))
    monkeypatch.setattr(bot, "_effective_market_config", lambda cfg: cfg)
    monkeypatch.setattr(bot, "_reference_root", lambda cfg: tmp_path / cfg.market)
    monkeypatch.setattr(bot, "load_config_cached", lambda _: SimpleNamespace(data=SimpleNamespace(
        parquet_root=tmp_path / "stocks")))
    monkeypatch.setattr(bot, "_preopen_reference_mode_generation", lambda _cfg, _exp, source: source)
    monkeypatch.setattr(bot, "_MODEL_INFERENCE_LOCK", ModelInferenceAdmission())
    monkeypatch.setattr(bot, "live_tw_public_source_read_guard", guard)
    monkeypatch.setattr(gate, "accepted_preopen_reference", lambda **kw: ReferenceGeneration(
        "preopen", DAY, PREVIOUS, "a" * 64, DAY + "T08:31:00+08:00"))
    monkeypatch.setattr(signal_engine, "prepare_preopen_reference_inputs",
                        lambda **kwargs: pytest.fail("futures cannot start a cold repair"))

    attempts = []

    def infer(market, **kwargs):
        attempts.append(market)
        assert kwargs["_futures_preopen_cut"] is cut and kwargs["publish_latest"] is False
        if market == "cold":
            raise PreparedReferenceInputPending("waiting for current warmed input")
        root = tmp_path / market
        path = candidate(root, market, "futures-reference", ready=times[0], futures_preview={
            "contract": CONTRACT, "input_generation": cut.generation,
            "observed_count": 1, "used_count": 1, "subscription_count": 1,
        })
        return SimpleNamespace(finish=lambda: signal_engine.LiveSignalResult({}, [], [], [], "", str(path.parent)))

    monkeypatch.setattr(bot, "generate_live_signal", infer)
    bot._run_preopen_reference_signals_sync(futures_cut=cut)
    assert attempts == ["cold", "hot"]
    assert (tmp_path / "hot" / REFERENCE_HEADS["futures_preopen"]).exists()
    assert not list(tmp_path.rglob("latest_signal.json"))
    times[0] = TICK.replace(hour=9, minute=0)
    bot._run_preopen_reference_signals_sync(futures_cut=cut)
    assert attempts == ["cold", "hot"]


def test_preopen_capsule_repair_is_local_and_accepts_only_the_requested_complete_day(monkeypatch):
    from stockagent.live import signal_engine as engine
    from stockagent.live.tw_day_trade_daily_references import PreparedReferencePending

    class Frozen(datetime):
        @classmethod
        def now(cls, zone=TAIPEI):
            return TICK.astimezone(zone)

    panel = SimpleNamespace(dates=[PREVIOUS])
    calls = []
    monkeypatch.setattr(engine, "datetime", Frozen)
    monkeypatch.setattr(engine, "loaded_implementation_identity", lambda: calls.append("code"))
    config = SimpleNamespace(data=object(), trading=SimpleNamespace(execution_mode="tw_day_trade"),
                             training=SimpleNamespace(lookback=1))
    monkeypatch.setattr(engine, "load_config", lambda _: config)
    monkeypatch.setattr(engine, "require_live_feature_source", lambda _: None)
    monkeypatch.setattr(engine, "_prepare_live_signal_inputs", lambda cfg, **kw: (
        calls.append(kw["panel_date"]) or panel, object(), {}))
    monkeypatch.setattr(engine, "_resolve_usable_panel_index", lambda *_: (0, None))
    monkeypatch.setattr(engine, "_price_snapshot", lambda **kw: pytest.fail("reference repair fetched quotes"))
    monkeypatch.setattr(engine, "_live_forward_outputs", lambda **kw: pytest.fail("reference repair acquired a GPU"))

    engine.prepare_preopen_reference_inputs(config_path="native.yaml", panel_date=PREVIOUS)
    with pytest.raises(PreparedReferencePending, match="accepted price date"):
        engine.prepare_preopen_reference_inputs(config_path="native.yaml", panel_date=DAY)
    assert calls == ["code", PREVIOUS, "code", DAY]


@pytest.mark.parametrize("handoff", ["available", "source_changed", "closed", "source_writer"])
def test_0830_pending_model_takes_idle_ticket_outside_source_lease_and_revalidates(
    tmp_path, monkeypatch, handoff,
):
    from scripts import run_tw_public_0830_check as gate
    from stockagent.live import signal_engine
    from stockagent.live.tw_public_source_guard import TWPublicSourceUpdatePending

    runtime = importlib.import_module("services.discord_bot.bot")
    now = [TICK]
    generation = ReferenceGeneration("preopen", DAY, PREVIOUS, "a" * 64,
                                     DAY + "T08:31:00+08:00")
    current = [generation]
    leases, attempts = [], []

    class Frozen(datetime):
        @classmethod
        def now(cls, zone=TAIPEI):
            return now[0].astimezone(zone)

    class Slot:
        held = False
        waited = False

        def acquire(self, blocking=True, timeout=-1, *, owner, priority):
            assert priority == 3 and owner == "preopen-reference:a"
            if not blocking:
                assert leases  # real owner busy when sampled
                return False
            assert 0 < timeout <= 2 and not leases
            self.held = self.waited = True
            if handoff == "source_changed":
                current[0] = None
            elif handoff == "closed":
                now[0] = TICK.replace(minute=42)
            return True

        def release(self):
            assert self.held
            self.held = False

    slot = Slot()

    @contextmanager
    def source(root, **kwargs):
        if handoff == "source_writer" and slot.waited:
            raise TWPublicSourceUpdatePending(root, root / "writer.lock")
        leases.append(root)
        try:
            yield
        finally:
            leases.pop()

    market = SimpleNamespace(config_path="a", day_trade_simulation_enabled=True,
                             signal_kwargs=lambda **kw: kw)
    monkeypatch.setattr(runtime, "ROOT", tmp_path)
    monkeypatch.setattr(runtime, "datetime", Frozen)
    monkeypatch.setattr(runtime, "_reference_session_pair", lambda _: (DAY, PREVIOUS))
    monkeypatch.setattr(runtime, "_scheduled_markets", lambda: ["a", "b"] if handoff == "closed" else ["a"])
    monkeypatch.setattr(runtime, "_resolve_market", lambda _: market)
    monkeypatch.setattr(runtime, "_effective_market_config", lambda cfg: cfg)
    monkeypatch.setattr(runtime, "load_config_cached", lambda _: SimpleNamespace(
        data=SimpleNamespace(parquet_root=tmp_path / "stocks")))
    monkeypatch.setattr(runtime, "_committed_reference", lambda *_: None)
    monkeypatch.setattr(runtime, "_preopen_reference_mode_generation", lambda c, e, src: src)
    monkeypatch.setattr(runtime, "_MODEL_INFERENCE_LOCK", slot)
    monkeypatch.setattr(runtime, "_reference_root", lambda _: tmp_path / "a")
    monkeypatch.setattr(runtime, "live_tw_public_source_read_guard", source)
    monkeypatch.setattr(gate, "accepted_preopen_reference", lambda **_: current[0])
    def infer(**kwargs):
        assert slot.held and leases and kwargs["publish_latest"] is False
        attempts.append("forward")
        def finish():
            assert not slot.held
            path = candidate(tmp_path/"a", "a", "real-version")
            return signal_engine.LiveSignalResult({}, [], [], [], "", str(path.parent))
        return SimpleNamespace(finish=finish)
    monkeypatch.setattr(runtime, "generate_live_signal", infer)
    result = runtime._run_preopen_reference_signals_sync()
    assert slot.waited and not slot.held and not leases
    assert attempts == (["forward"] if handoff == "available" else [])
    assert not list(tmp_path.rglob("latest_signal.json"))
    row = json.loads((tmp_path / "artifacts/discord_bot/reference_progress"/DAY/"preopen.json").read_text())
    assert row["modes"]["a"]["state"] == {
        "available": "published", "source_changed": "source_or_model_changed",
        "closed": "start_window_closed", "source_writer": "source_writer_busy"}[handoff]
    if handoff == "closed":
        assert row["modes"]["b"]["state"] == "not_attempted"
    assert (result == 1.) is (handoff in {"source_changed", "source_writer"})


def test_0830_progress_preserves_first_failure_time_after_success(tmp_path):
    from stockagent.live.tw_day_trade_daily_references import record_preopen_progress
    later = TICK.replace(minute=33)
    for now, reason in [(TICK, "source_writer_busy"), (later, "published")]:
        record_preopen_progress(tmp_path, started=now, observed=now, owner_run_id="native",
            modes={"a": {"state": reason, "at": now.isoformat()}}, stage="round_finished")
    rows = json.loads((tmp_path/"artifacts/discord_bot/reference_progress"/DAY/"preopen.json").read_text())
    assert rows["modes"]["a"]["state"] == "published"
    assert rows["reason_history"]["a"]["source_writer_busy"]["first_at"] == TICK.isoformat()
    assert rows["reason_history"]["a"]["published"]["first_at"] == later.isoformat()


def test_0830_scheduler_arms_before_boundary_and_fast_retries_without_replaying(monkeypatch):
    import asyncio
    from datetime import timedelta

    runtime = importlib.import_module("services.discord_bot.bot")
    now = [TICK.replace(minute=29, second=46)]
    sleeps, starts = [], []
    class Frozen(datetime):
        @classmethod
        def now(cls, zone=TAIPEI):
            return now[0].astimezone(zone)
    async def sleep(seconds):
        sleeps.append(seconds)
        now[0] += timedelta(seconds=seconds)
    async def in_worker(fn):
        assert fn is runtime._run_preopen_reference_signals_sync
        starts.append(now[0])
        return 1.0 if len(starts) == 1 else None
    monkeypatch.setattr(runtime, "datetime", Frozen)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(asyncio, "to_thread", in_worker)
    asyncio.run(runtime.preopen_reference_signal.coro())
    assert sleeps == [14., 1.]
    assert [v.time().isoformat() for v in starts] == ["08:30:00", "08:30:01"]
    now[0] = TICK.replace(minute=48)
    asyncio.run(runtime.preopen_reference_signal.coro())
    assert len(starts) == 2  # a missed window is not a retrospective publication
