"""Layout-only exchange, independent backup admission and rollback."""
import json
from pathlib import Path
import tempfile

import pytest

from stockagent.live import paper_journal as journal, paper_recovery as recovery, paper_signal_tiering as tier


@pytest.mark.parametrize("marker", ["retained", "", "unrecognized", "duplicate", None])
def test_only_fresh_paper_responses_authorize_reader_handoff(monkeypatch, marker):
    from email.message import Message
    from io import BytesIO
    from scripts import activate_tw_day_trade_signal_tiers as deploy
    from scripts import activate_tw_dashboard_reader_overlay as overlay

    # A valid retained body can be byte-identical to the last acknowledged state.
    modes = [{"market": str(n)} for n in range(8)]
    body = json.dumps({"simulation_only": True, "production_order_possible": False,
                       "modes": modes}).encode()
    requests = []

    def answer():
        reply = BytesIO(body)
        reply.status = 200
        reply.headers = Message()
        if marker is not None:
            reply.headers["X-StockAgent-Paper-View"] = marker
            if marker == "duplicate":
                reply.headers["x-stockagent-paper-view"] = "retained"
        return reply

    class Local:
        def __init__(self, host, port, *, timeout):
            assert (host, port, timeout) == ("127.0.0.1", 8770, 15)
        def request(self, method, target, **options):
            assert method == "GET" and target == "/tw-day-trade/api/live-snapshot"
            requests.append(target)
        def getresponse(self):
            return answer()
        def close(self):
            pass

    monkeypatch.setattr(deploy, "HTTPConnection", Local)
    if marker is None:
        assert overlay.read_paper_roster(deploy.live_api) == [str(i) for i in range(8)]
    else:
        with pytest.raises(OSError, match="current paper"):
            overlay.read_paper_roster(deploy.live_api)
    assert len(requests) == 1


@pytest.mark.parametrize("status", [204, 302, 304, 500, 503])
def test_control_snapshot_rejects_unexpected_status_without_following_redirects(monkeypatch, status):
    from email.message import Message
    from io import BytesIO
    from scripts import activate_tw_day_trade_signal_tiers as deploy

    called = []

    class Local:
        def __init__(self, host, port, *, timeout):
            assert host == "127.0.0.1" and port == 8770
        def request(self, method, target, **options):
            called.append((method, target))
        def getresponse(self):
            reply = BytesIO(b"{}")
            reply.status = status
            reply.headers = Message()
            reply.headers["Location"] = "/unused"
            return reply
        def close(self):
            called.append("closed")

    monkeypatch.setattr(deploy, "HTTPConnection", Local)
    with pytest.raises(deploy.HTTPError) as caught:
        deploy.live_api()
    assert caught.value.code == status
    assert called == [("GET", "/tw-day-trade/api/live-snapshot"), "closed"]


@pytest.mark.parametrize("content", [None, True, -1, 0, 2, "1", 1.0])
def test_signal_handoff_requires_the_acknowledged_content_revision(monkeypatch, content):
    from hashlib import sha256
    from scripts import activate_tw_day_trade_signal_tiers as deploy

    markets = [str(i) for i in range(8)]
    view = dict(engine_generation=sha256(b"public_paper_engine_v1:current").hexdigest()[:32],
                simulation_only=True, production_order_possible=False,
                modes=[{"market": m} for m in markets], state_revision=3)
    if content is not None:
        view["content_revision"] = content
    ack = {"engine_run_id": "current", "state_revision": 3, "content_revision": 1}
    monkeypatch.setattr(deploy, "live_api", lambda: view)
    with pytest.raises(OSError, match="exact paper"):
        deploy._reader_at(ack, markets)
    view["content_revision"] = 1
    deploy._reader_at(ack, markets)
    with pytest.raises(OSError, match="exact paper"):
        deploy._reader_at({**ack, "content_revision": content}, markets)


@pytest.fixture
def staged_layout(tmp_path):
    live, work, seed, candidate = (tmp_path / name for name in ("live", "work", "seed", "closed"))
    for path in (live, work, seed, candidate):
        path.mkdir(mode=0o700)
    history = b'{"session_date":"2026-11-18","target_weight":0.5}\n' * 200
    closed = b'{"session_date":"2026-11-19","target_weight":0.1}\n' * 70
    signals = live / "signals.jsonl"
    signals.write_bytes(history)
    starter = journal.stage_sparse_signal_journal(signals, seed / signals.name, sealed_prefix_bytes=len(history),
                                                   expected_generation=tier._member(signals))
    with signals.open("ab") as stream:
        stream.write(closed)
    witness = journal.verify_raw_signal_prefix(signals, prefix_bytes=len(history), expected_generation=tier._member(signals))
    target = candidate / signals.name
    proof = journal.stage_signal_journal_successor(signals, seed / signals.name, target, sealed_prefix_bytes=len(history + closed),
                                                  parent_readback=starter, source_prefix=witness)
    proof.update(candidate=str(target), source_prefix_readback=witness)
    other = live / "orders.jsonl"
    other.write_bytes(b'{"order":"test orders stay unchanged"}\n')
    journal.publish_snapshot(other, operation="seed")
    # Require a physically distinct filesystem for the independent oracle.
    if not Path("/dev/shm").is_dir() or Path("/dev/shm").stat().st_dev == live.stat().st_dev:
        pytest.skip("requires an independent tmpfs for the tiny archive fixture")
    with tempfile.TemporaryDirectory(dir="/dev/shm") as temporary:
        e = Path(temporary) / "backup"
        archive = recovery.prepare_archive(candidate, e)
        recovery.restore_archive(e, Path(temporary) / "oracle")
        accepted = {"state": "independent_current_signal_member_restored_not_promoted", "independent_restore_verified": True,
                    "scoped_to_signal_member": True, "backup": str(e), "logical_bytes": proof["logical_bytes"],
                    "head_sha256": proof["head_sha256"], "archive_sha256": archive["archive_sha256"],
                    "logical_sha256": archive["files"][signals.name]["sha256"],
                    "archive_generation": list(tier._member(e / "original.zip")),
                    "manifest_generation": list(tier._member(e / "manifest.json"))}
        yield live, work, proof, accepted, history + closed


def test_install_retains_original_and_restarts_append_on_same_closed_head(staged_layout):
    live, work, stage, restore, original = staged_layout
    signals = live / "signals.jsonl"
    input_generation = tier._member(signals)
    order_layout = journal._pointer(live / "orders.jsonl")
    plan = tier.stage_install(live, work, stage, restore)
    assert signals.read_bytes() == original and tier._member(signals) == input_generation
    assert not journal.managed(signals)
    result = tier.install_stopped(work)
    retained = Path(plan["incoming"])
    assert result["state"] == "installed_waiting_native_acceptance" and retained.read_bytes() == original
    assert signals.stat().st_blocks == 0 and journal.recover_pending_journal_heads(live) == []
    with journal.open_paper_journal(signals) as stream:
        assert stream.read() == original
    assert journal._pointer(live / "orders.jsonl") == order_layout
    extension = b'{"session_date":"2026-11-20","target_weight":0.2}\n'
    held = retained.with_name("hidden-for-isolated-append-audit.jsonl")
    retained.rename(held)
    assert not retained.exists()
    journal.append_paper_journal(signals, extension, require_line_boundary=True)
    assert journal.recover_pending_journal_heads(live) == []
    with journal.open_paper_journal(signals) as stream:
        assert stream.read() == original + extension
    held.rename(retained)
    with pytest.raises(OSError, match="history already advanced"):
        tier.rollback_stopped(work)
    assert retained.read_bytes() == original


@pytest.mark.parametrize("changed", ("append", "encoded_chunk"))
def test_early_raw_retirement_requires_exact_closed_and_readable_object_set(staged_layout, changed):
    from scripts.retire_tw_signal_tier_original import verify_exact_installed_closed_prefix

    live, work, stage, restore, original = staged_layout
    tier.stage_install(live, work, stage, restore)
    plan = tier.install_stopped(work)
    source = live / "signals.jsonl"
    snapshot = journal.JournalSnapshot(source)
    receipt = verify_exact_installed_closed_prefix(source, snapshot, plan)
    assert receipt["closed_prefix_bytes"] == len(original)
    assert receipt["additional_e_restore_performed"] is False
    if changed == "append":
        journal.append_paper_journal(source, b'{"session_date":"2026-11-20"}\n')
        snapshot = journal.JournalSnapshot(source)
    else:
        member = live / journal.DIRECTORY / (snapshot.chunks[0]["sha256"] + ".zst")
        member.unlink()
    with pytest.raises(OSError):
        verify_exact_installed_closed_prefix(source, snapshot, plan)
    assert Path(plan["incoming"]).read_bytes() == original


def test_failed_pointer_publication_cannot_expose_holes_and_can_restore_raw(staged_layout, monkeypatch):
    live, work, stage, restore, original = staged_layout
    signals = live / "signals.jsonl"
    tier.stage_install(live, work, stage, restore)
    with monkeypatch.context() as patch:
        def crash(*args, **kwargs):
            raise OSError("injected pointer publication failure")
        patch.setattr(journal, "_write_projection_head", crash)
        with pytest.raises(OSError, match="injected"):
            tier.install_stopped(work)
    assert journal.managed(signals) and signals.stat().st_blocks == 0
    with pytest.raises(OSError):
        with journal.open_paper_journal(signals):
            pytest.fail("holes reached a legacy reader")
    rolled = tier.rollback_stopped(work)
    assert rolled["state"] == "rolled_back_before_new_append"
    assert not journal.managed(signals) and signals.read_bytes() == original


def test_disallows_missing_or_changed_backup(staged_layout):
    live, work, stage, restore, original = staged_layout
    with pytest.raises(ValueError, match="independently restored"):
        tier.stage_install(live, work, stage, {**restore, "independent_restore_verified": False})
    assert not list(work.iterdir()) and (live / "signals.jsonl").read_bytes() == original
    tier.stage_install(live, work, stage, restore)
    (Path(restore["backup"]) / "manifest.json").touch()
    with pytest.raises(OSError, match="backup changed"):
        tier.install_stopped(work)
    assert not journal.managed(live / "signals.jsonl")


def test_native_acceptance_protects_other_journals_and_their_heads(staged_layout):
    from scripts.activate_tw_day_trade_signal_tiers import untouched_journals
    from stockagent.live.tw_day_trade_service_sync import paper_journal_generations

    live, work, stage, restore, _original = staged_layout
    previous = {"journals": paper_journal_generations(live)}
    tier.stage_install(live, work, stage, restore)
    tier.install_stopped(work)
    current = {"journals": paper_journal_generations(live)}
    assert previous != current  # raw signal inode, enrolled sentinel, new head
    assert untouched_journals(previous) == untouched_journals(current)
    journal.append_paper_journal(live / "orders.jsonl", b'{"order":"different durable ledger"}\n')
    assert untouched_journals(current) != untouched_journals({"journals": paper_journal_generations(live)})


def test_representation_handoff_reuses_only_exact_session_index_and_projection(staged_layout, tmp_path, monkeypatch):
    from scripts.rebind_tw_signal_tier_read_model import reconcile
    from stockagent.live import tw_day_trade_dashboard as dashboard

    live, work, stage, restore, original = staged_layout
    signal = live / "signals.jsonl"
    monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(tmp_path))
    index = dashboard._ledger_session_index(signal, recorded_at_fallback=False)
    index_path = dashboard._persistent_ledger_index_path(signal, recorded_at_fallback=False)
    persisted = index_path.read_bytes()
    root = dashboard._detail_session_projection_root(signal, dashboard._SIGNAL_PAGE_COLUMN_TYPES)
    assert index.line_count == 270
    # The exact storage witness depends on the body bytes and the established
    # span receipt, not an eager Parquet decode. One invalid shard is not reused.
    import hashlib
    root.mkdir()
    for day, ranges in index.spans.items():
        body = (root / f"{day}.parquet")
        body.write_bytes(b"unchanged fixture body")
        payload = {"schema_version": dashboard._DETAIL_SESSION_PROJECTION_VERSION, "source": str(signal),
                   "source_identity": list(tier._member(signal)[:2]), "source_lineage": index.lineage,
                   "spans": [list(span) for span in ranges], "source_observed_size": index.observed_size,
                   "source_modified_ns": index.modified_ns, "source_changed_ns": index.changed_ns,
                   "parquet_sha256": (hashlib.sha256(body.read_bytes()).hexdigest() if day == "2026-11-19" else "bad"),
                   "rows": 1}
        (root / f"{day}.json").write_text(json.dumps(payload))
    tier.stage_install(live, work, stage, restore)
    tier.install_stopped(work)
    index_path.write_text(json.dumps({**json.loads(persisted), "prefix_sha256": "f" * 64}))
    with pytest.raises(OSError, match="full-stream SHA"):
        reconcile(work, apply=False)
    index_path.write_bytes(persisted)
    assert reconcile(work, apply=False)["reusable_session_projections"] == 1
    assert index_path.read_bytes() == persisted
    result = reconcile(work, apply=True)
    assert result["state"] == "rebound_verified" and result["logical_size"] == len(original)
    assert result["reused_latest_projection"] and result["historical_jsonl_bytes_reindexed"] == 0
    dashboard._LEDGER_SESSION_INDEX_CACHE.pop((signal.resolve(), False), None)

    def no_history_parse(*args, **kwargs):
        pytest.fail("the proof-bound date index should be a cold disk hit")

    monkeypatch.setattr(dashboard, "_ledger_line_session_date", no_history_parse)
    adopted = dashboard._ledger_session_index(signal, recorded_at_fallback=False)
    assert adopted.spans == index.spans and adopted.line_count == index.line_count
    assert adopted.lineage == index.lineage and adopted.inode != index.inode and adopted.journal_head == stage["head_sha256"]
    assert dashboard._validated_projected_ledger_session_file(signal, index=adopted, session_date="2026-11-18",
                                                             projected_schema=dashboard._SIGNAL_PAGE_COLUMN_TYPES) is None


def test_retirement_rejects_partial_actual_browser_or_native_write_receipt(tmp_path):
    from scripts.retire_tw_signal_tier_original import EXPECTED, require_actual_opening_readback

    path = tmp_path / "actual-readback.json"
    evidence = {"contract": "actual_public_tw_signal_handoff_20261120_v1", "session_date": "2026-11-20",
                "native_post_cutover_write": {"accepted": True, "appended_bytes": 52}}
    complete = {"accepted": True, "on_time": True, "navigation_count_after_initial": 0,
                "per_mode": dict.fromkeys(EXPECTED, {})}
    evidence.update(preopen_0830=complete, opening_0900={**complete, "navigation_count_after_initial": 1})
    path.write_text(json.dumps(evidence))
    with pytest.raises(ValueError, match="opening_0900"):
        require_actual_opening_readback(path)
    evidence.update(opening_0900=complete)
    path.write_text(json.dumps(evidence))
    assert require_actual_opening_readback(path)["native_post_cutover_write"]["appended_bytes"] == 52


def test_retirement_rejects_original_equivalence_when_raw_is_visible_or_release_changes(tmp_path, monkeypatch):
    import hashlib
    from scripts import retire_tw_signal_tier_original as retirement

    releases = {role: tmp_path / f"{role}-release.json" for role in ("public", "engine")}
    for file in releases.values():
        file.write_text('{"state":"pinned"}')
    monkeypatch.setattr(retirement, "configured_release", lambda _root, *, role: releases[role])
    plan = {"head": {"sha256": "a"}, "logical_sha256": "b", "retained_generation": [1, 2, 3]}
    out = tmp_path / "no-original-equivalence.json"
    with pytest.raises(ValueError, match="isolated"):
        retirement.require_no_original_equivalence(tmp_path, plan)

    facts = {"modes": dict.fromkeys(retirement.EXPECTED, {}),
             "sessions": dict.fromkeys(("2026-01-05", "2026-08-13", "2026-11-19"),
                                      dict(signals={"total": 1}, positions={"total": 1}, minute_series_sha256="c"))}
    proof = {"contract": "tw_closed_signals_without_raw_original_v1", "closed_head_sha256": "a",
             "logical_sha256": "b", "hidden_original_generation": [1, 2, 3],
             "private_namespace_mask_verified": False,
             "readback_with_original": facts, "readback_without_original": facts,
             "engine_restart": {"status": "accepted", "inventory_restored_exactly": True,
                                "complete_mode_values_verified": True, "committed_financial_boundary_verified": True,
                                "production_state_modified": False, "production_order_possible": False,
                                "markets": dict.fromkeys(retirement.EXPECTED, {})},
             "releases": {role: {"receipt": str(file), "sha256": hashlib.sha256(file.read_bytes()).hexdigest()}
                          for role, file in releases.items()}}
    out.write_text(json.dumps(proof))
    with pytest.raises(ValueError, match="disagrees"):
        retirement.require_no_original_equivalence(tmp_path, plan)
    proof["private_namespace_mask_verified"] = True
    out.write_text(json.dumps(proof))
    assert retirement.require_no_original_equivalence(tmp_path, plan) == out
    releases["public"].write_text('{"state":"changed"}')
    with pytest.raises(ValueError, match="public code release"):
        retirement.require_no_original_equivalence(tmp_path, plan)


@pytest.mark.parametrize("case", [
    "success", "reader_api", "stop_timeout", "reader_timeout", "writer_timeout",
    "stopped_modes", "stopped_orders", "stop_owner", "writer_pin", "pin_unknown", "failed_install",
    "new_run_missing", "advanced", "taken_over", "other_head", "unconfirmed_start",
    "failed_api", "failed_ack", "wrong_api_owner", "wrong_api_revision", "market_mismatch",
    "paper_flag", "api_replacement", "failed_record", "accepted_record", "restore_record",
    "candidate_ack_again", "prior_ack_again", "other_public", "restore_ledger", "lost_backup",
    "cold_success", "lost_during_startup",
    "pre_reader_engine", "pre_reader_discord", "engine_during_reader_pin", "discord_during_reader_pin",
    "engine_repin_during_reader_pin", "public_during_engine_pin", "public_repin_during_engine_pin",
    "late_reader_target", "late_stop_target", "late_start_target",
    "fence_public", "fence_engine", "fence_discord", "fence_pin", "fence_ack", "fence_ack_type",
    "fence_state", "fence_content", "fence_run", "fence_generation", "fence_admission", "fence_readiness",
    "prestop_content", "prestop_ack", "restored_ack",
    "heartbeat", "heartbeat_twice", "heartbeat_regression", "heartbeat_unchanged_id",
    "heartbeat_changed_data", "heartbeat_bad_contract", "heartbeat_missing", "heartbeat_changed_type",
    "protected_session", "late_work", "late_plan", "late_owner",
    "stopped_revision", "stopped_candidate_revision", "stopped_candidate_projection",
])
def test_signal_activation_preserves_commit_and_checks_both_invocations(staged_layout, monkeypatch, case):
    """Use actual journal exchanges. Only the native service boundary is simulated."""
    from contextlib import nullcontext
    from hashlib import sha256
    from types import SimpleNamespace
    from datetime import datetime

    from scripts import activate_tw_day_trade_signal_tiers as deploy

    live, work, stage, archive, original = staged_layout
    receipt = tier.stage_install(live, work, stage, archive)
    current = live / "signals.jsonl"
    bot = {"live_implementation_admission": {"code_sha256": "a"*64, "entrypoint_sha256": "b"*64}}
    signals = {f"market-{i}": f"s{i}" for i in range(8)}
    state = {"modes": {k: {"initial_capital_twd": 1000} for k in signals}}
    restart = {"engine_run_id": "old", "engine_state_revision": 17, "signal_ids": signals}
    pin = {"engine": work / "old-engine", "public": work / "old-public"}
    prior = pin.copy()
    engine, public = work / "new-engine", work / "new-public"
    units = {deploy.ENGINE: 11, deploy.PUBLIC: 31, deploy.controller.SERVICES[0]: 51}
    run, revision = "old", 17
    calls, records = [], []
    extra = b'{"session_date":"2026-11-20","target_weight":0.2}\n'

    final_check, armed, fired = False, None, False
    trial_fences = 0
    trial_views = 0

    def member(name):
        nonlocal fired
        if name == deploy.controller.SERVICES[0] and not fired:
            if case == "late_reader_target" and pin["public"] == public and not calls:
                units[deploy.PUBLIC] += 5
                fired = True
            if ((case == "late_stop_target" and armed == "stop")
                    or (case == "late_start_target" and armed == "start")):
                units[deploy.ENGINE] += 5
                fired = True
        return {"ActiveState": "active" if units[name] else "inactive", "MainPID": str(units[name]),
                "InvocationID": f"inv-{units[name]}"}

    def pid(*args, role):
        return units[deploy.ENGINE if role == "engine" else deploy.PUBLIC] + 1000

    def bindings(release, root, *, role):
        if pin[role] != release:
            raise OSError("unverified pin")

    def install(release, root, *, role, rollback_from=None, **kw):
        assert kw["expected_previous"] == pin[role]
        if role == "public" and release == prior["public"]:
            assert pin[role] == rollback_from == public
        if role == "engine" and release == engine and case in {"writer_pin", "pin_unknown"}:
            problem = OSError("rejected engine pin")
            problem.unit_rollback_verified = case == "writer_pin"
            raise problem
        pin[role] = release
        if role == "public" and release == public:
            if case == "engine_during_reader_pin":
                units[deploy.ENGINE] += 1
            if case == "discord_during_reader_pin":
                units[deploy.controller.SERVICES[0]] += 1
            if case == "engine_repin_during_reader_pin":
                pin["engine"] = work / "foreign"
        if role == "engine" and release == engine:
            if case == "public_during_engine_pin":
                units[deploy.PUBLIC] += 1
            if case == "public_repin_during_engine_pin":
                pin["public"] = work / "foreign"

    def writer(action, service, **kw):
        nonlocal run, revision
        calls.append((action, service))
        if service == deploy.PUBLIC:
            assert action == "restart"
            units[service] += 1
            if case == "reader_timeout":
                raise TimeoutError("unconfirmed reader")
        elif action == "stop":
            assert units[service]
            units[service] = 0
            if case == "stop_timeout":
                raise TimeoutError("stop result unknown")
            if case == "stopped_modes":
                next(iter(state["modes"].values()))["initial_capital_twd"] = 900
            if case == "stopped_orders":
                (live / "orders.jsonl").write_bytes(b'{}\n')
            if (case == "stopped_revision" and run == "old"
                    or case == "stopped_candidate_revision" and run == "trial"):
                revision += 1
            if case == "stop_owner":
                units[service] = 41
        else:
            assert action == "start" and service == deploy.ENGINE and not units[service]
            revision += 1
            if pin["engine"] == engine:
                assert journal.managed(current)
                run = "trial" if case != "new_run_missing" else "old"
                units[service] = 12
                if case == "writer_timeout":
                    raise TimeoutError("start result unknown")
                if case == "unconfirmed_start":
                    units[service] = 11
                if case == "advanced":
                    journal.append_paper_journal(current, extra, require_line_boundary=True)
                if case == "lost_backup":
                    Path(receipt["manifest"]).touch()
            else:
                assert not journal.managed(current) and current.read_bytes() == original
                run, units[service] = "restored", 13
                if case == "restore_ledger":
                    (live / "fills.jsonl").write_bytes(b'{}\n')

    def fence(path):
        nonlocal trial_fences, final_check
        if run == "trial":
            trial_fences += 1
            if trial_fences == 2:
                final_check = True
                victim = {"fence_public": deploy.PUBLIC, "fence_engine": deploy.ENGINE,
                          "fence_discord": deploy.controller.SERVICES[0]}.get(case)
                if victim:
                    units[victim] += 5
                if case == "fence_pin":
                    pin["public"] = work / "foreign"
        drift = case == "stopped_candidate_projection" and run == "trial" and units[deploy.ENGINE] == 0
        return {"state_revision": revision, "engine_run_id": run, "projections": {"status": int(drift)},
                "journals": deploy.paper_journal_generations(live)}

    def ack(**kw):
        received = run
        if run == "restored":
            if case == "prior_ack_again":
                received = "old"
            if case == "candidate_ack_again":
                received = "trial"
        matched = not (run == "restored" and case == "failed_ack")
        receipt = {"engine_run_id": received, "state_revision": revision, "content_revision": 11,
                   "heartbeat_at": "2026-12-14T08:29:20+08:00", "orders": 1,
                   "durability_ack": {"contract": "post_commit_directory_fsync_v1", "commit_id": "marker-" + run}}
        if final_check and run == "trial":
            if case == "fence_ack":
                matched = False
            if case == "fence_ack_type":
                matched = 1
            if case == "fence_state":
                receipt["state_revision"] += 1
            if case == "fence_content":
                receipt["content_revision"] += 1
            if case == "fence_run":
                receipt["engine_run_id"] = "replaced"
            if case == "fence_generation":
                receipt["durability_ack"]["commit_id"] = "other"
            if case.startswith("heartbeat"):
                second = case == "heartbeat_twice" and trial_views > 1
                receipt["heartbeat_at"] = "2026-12-14T08:29:" + ("40" if second else "30") + "+08:00"
                if case != "heartbeat_unchanged_id":
                    receipt["durability_ack"]["commit_id"] = "third" if second else "second"
                if case == "heartbeat_regression":
                    receipt["heartbeat_at"] = "2026-12-14T08:29:10+08:00"
                if case == "heartbeat_changed_data":
                    receipt["orders"] = 2
                if case == "heartbeat_changed_type":
                    receipt["orders"] = True
                if case == "heartbeat_bad_contract":
                    receipt["durability_ack"]["contract"] = "unknown"
                if case == "heartbeat_missing":
                    del receipt["durability_ack"]
            if case == "fence_admission":
                return receipt, {"live_implementation_admission": {}}, {"matched": True}
        if run == "restored" and case == "restored_ack" and restored_seen:
            matched = False
        return receipt, bot, {"matched": matched}

    def ready(b, s, plan, *, now, expected_code, expected_entrypoint):
        assert plan == restart and b == bot and expected_code == "a"*64 and expected_entrypoint == "b"*64
        return not (case == "fence_readiness" and run == "trial" and final_check)

    cold = []
    restored_seen = initial_seen = False

    def view():
        nonlocal restored_seen, initial_seen, trial_views
        if run == "trial":
            trial_views += 1
        if run == "restored":
            restored_seen = True
        if run == "old" and pin["public"] == public:
            initial_seen = True
        if case in {"cold_success", "lost_during_startup"} and run == "old" and pin["public"] == public:
            cold.append(len(cold))
            if len(cold) == 1:
                if case == "lost_during_startup":
                    units[deploy.PUBLIC] += 1
                raise deploy.URLError(ConnectionRefusedError("listener not started yet"))
        if run == "old" and case == "reader_api" and pin["public"] == public:
            raise OSError("candidate cannot read prior commit")
        if (run == "trial" and not case.startswith(("fence_", "late_", "prestop_", "heartbeat"))
                and case not in {"success", "accepted_record", "cold_success"}):
            if case == "taken_over":
                units[deploy.ENGINE] += 5
            if case == "other_public":
                units[deploy.PUBLIC] += 5
            if case == "other_head":
                member = tier._plan(work)[1]
                member["head"] = "foreign"
                (work / tier.INTENT).write_text(json.dumps(member))
            raise OSError("candidate readback failed")
        if run == "restored" and case == "failed_api":
            raise OSError("original reader unavailable")
        if run == "restored" and case == "api_replacement":
            units[deploy.PUBLIC] += 5
        markets = list(signals)
        if run == "restored" and case == "market_mismatch":
            markets[3] = markets[1]
        source = "trial" if run == "restored" and case == "wrong_api_owner" else run
        return {"modes": [{"market": k} for k in markets], "simulation_only": True,
                "production_order_possible": bool(run == "restored" and case == "paper_flag"),
                "content_revision": 11,
                "state_revision": revision + int(run == "restored" and case == "wrong_api_revision"),
                "engine_generation": sha256(("public_paper_engine_v1:" + source).encode()).hexdigest()[:32]}

    def record(status, **info):
        if (case == "accepted_record" and status.startswith("native_accepted")
                or case == "failed_record" and status.startswith("sparse_projection")
                or case == "restore_record" and status.startswith("rolled_back")):
            raise OSError("record unavailable")
        records.append((status, info))

    if case == "failed_install":
        monkeypatch.setattr(journal, "_write_projection_head",
                            lambda *_: (_ for _ in ()).throw(OSError("head EIO")))
    monkeypatch.setattr(deploy, "manager", writer)
    monkeypatch.setattr(deploy, "live_api", view)
    monkeypatch.setattr(deploy, "_acquire_engine_lock", lambda *_: nullcontext())
    monkeypatch.setattr(deploy, "configured_release", lambda _, *, role: pin[role])
    monkeypatch.setattr(deploy, "verify_configured_bindings", bindings)
    def frozen(pin_path, _root):
        nonlocal armed
        if pin_path == engine:
            armed = "start"

    monkeypatch.setattr(deploy, "verify_frozen_source", frozen)
    monkeypatch.setattr(deploy, "native_owner_pid", pid)
    monkeypatch.setattr(deploy, "install_drop_in", install)
    monkeypatch.setattr(deploy, "_verify_role", lambda p, role: {"native_python_pid": pid(role=role)})
    monkeypatch.setattr(deploy, "committed_financial_fence", fence)
    def native(path):
        nonlocal armed
        late = any(status == "writer_stop_requested" for status, _ in records) and pin["public"] == public
        if late:
            armed = "stop"
        if initial_seen and pin["public"] == public and case == "prestop_ack":
            raise OSError("durable ACK lost after local HTTP acceptance")
        if initial_seen and pin["public"] == public and case == "prestop_content":
            return state, {**ack()[0], "content_revision": 12}, bot, restart
        if late and case == "late_work":
            raise ValueError("Discord has active, pending or unknown work")
        if late and case == "late_owner":
            units[deploy.ENGINE] += 1
        return state, ack()[0], bot, ({**restart, "engine_state_revision": 18}
                                     if late and case == "late_plan" else restart)

    def wall_now():
        protected = case == "protected_session" and any(s == "writer_stop_requested" for s, _ in records)
        return datetime.fromisoformat("2026-12-14T08:30:00+08:00" if protected else "2026-12-14T08:29:59+08:00")

    monkeypatch.setattr(deploy, "now", wall_now)
    monkeypatch.setattr(deploy, "_native_inputs", native)
    monkeypatch.setattr(deploy.controller, "owner", member)
    monkeypatch.setattr(deploy.controller, "read_object", lambda path: state)
    monkeypatch.setattr(deploy.controller, "read_fresh_ack_pair", ack)
    monkeypatch.setattr(deploy.controller, "native_ready", ready)
    clock = iter(range(0, 2000, 60))
    monkeypatch.setattr(deploy, "time", SimpleNamespace(monotonic=lambda: next(clock), sleep=lambda _: None))

    tx = deploy._Handoff(work, current, receipt, *prior.values(), state, bot, restart)
    if case.startswith("heartbeat"):
        if case == "heartbeat":
            deploy._apply(tx, engine, public, record)
            assert records[-1][0].startswith("native_accepted") and not tx.uncertain
        else:
            with pytest.raises((ValueError, OSError, RuntimeError)):
                deploy._apply(tx, engine, public, record)
            assert tx.uncertain and records[-1][1]["service_restore_verified"] is False
        assert trial_views == (2 if case in {"heartbeat", "heartbeat_twice"} else 1)
        assert calls == [("restart", deploy.PUBLIC), ("stop", deploy.ENGINE), ("start", deploy.ENGINE)]
        return
    if case in {"late_reader_target", "late_stop_target", "late_start_target"} or case.startswith("fence_"):
        with pytest.raises((RuntimeError, OSError, ValueError)):
            deploy._apply(tx, engine, public, record)
        assert tx.uncertain and records[-1][1]["service_restore_verified"] is False
        assert not any(status.startswith("native_accepted") for status, _ in records)
        steps = [("restart", deploy.PUBLIC), ("stop", deploy.ENGINE), ("start", deploy.ENGINE)]
        if case.startswith("fence_"):
            assert final_check and calls == steps
        else:
            assert fired
            assert calls == steps[:{"late_reader_target": 0, "late_stop_target": 1, "late_start_target": 2}[case]]
        if len(calls) >= 2:
            assert (work / "retained-original-signals.jsonl").read_bytes() == original
        else:
            assert current.read_bytes() == original and not journal.managed(current)
        return
    if case in {"prestop_content", "prestop_ack"}:
        with pytest.raises((ValueError, RuntimeError, OSError)):
            deploy._apply(tx, engine, public, record)
        assert initial_seen and calls and all(name == deploy.PUBLIC for _, name in calls)
        assert not any(status == "writer_stop_requested" for status, _ in records)
        assert current.read_bytes() == original and not journal.managed(current)
        return
    if case == "restored_ack":
        with pytest.raises(OSError, match="candidate readback failed"):
            deploy._apply(tx, engine, public, record)
        assert restored_seen and run == "restored" and pin == prior
        assert records[-1][0] == "activation_failed_recovery_unverified"
        assert records[-1][1]["service_restore_verified"] is False
        return
    if case in {"pre_reader_engine", "pre_reader_discord", "engine_during_reader_pin",
                "discord_during_reader_pin", "engine_repin_during_reader_pin",
                "public_during_engine_pin", "public_repin_during_engine_pin"}:
        if case == "pre_reader_engine":
            units[deploy.ENGINE] += 1
        if case == "pre_reader_discord":
            units[deploy.controller.SERVICES[0]] += 1
        with pytest.raises((RuntimeError, OSError)):
            deploy._apply(tx, engine, public, record)
        if case in {"public_during_engine_pin", "public_repin_during_engine_pin"}:
            assert calls == [("restart", deploy.PUBLIC), ("stop", deploy.ENGINE)]
            assert (work / "retained-original-signals.jsonl").read_bytes() == original
        else:
            assert calls == []
            if case in {"pre_reader_engine", "pre_reader_discord"}:
                assert pin == prior
            assert current.read_bytes() == original and not journal.managed(current)
        assert run == "old" and records[-1][1]["service_restore_verified"] is False
        return
    if case in {"protected_session", "late_work", "late_plan", "late_owner", "lost_during_startup"}:
        with pytest.raises((ValueError, OSError, RuntimeError)):
            deploy._apply(tx, engine, public, record)
        assert calls and all(name == deploy.PUBLIC for _, name in calls)
        assert not journal.managed(current) and current.read_bytes() == original
        if case in {"late_owner", "lost_during_startup"}:
            assert calls == [("restart", deploy.PUBLIC)]
            assert records[-1][1]["service_restore_verified"] is False
            assert pin["public"] == public
        assert run == "old" and pin["engine"] == prior["engine"]
        assert not any(name == "native_accepted_pending_public_and_natural_append" for name, _ in records)
        return
    if case in {"success", "cold_success"}:
        deploy._apply(tx, engine, public, record)
        if case == "cold_success":
            assert cold == [0, 1]
        assert records[-1][0].startswith("native_accepted")
        assert records[-1][1]["public_owner"] == member(deploy.PUBLIC)
        assert records[-1][1]["engine_owner"] == member(deploy.ENGINE)
    else:
        with pytest.raises((OSError, RuntimeError)) as failure:
            deploy._apply(tx, engine, public, record)
        if case == "restore_record":
            assert str(failure.value) == "candidate readback failed"
            assert any("failure receipt" in s for s in failure.value.__notes__)
            assert pin == prior and run == "restored"
        elif case != "accepted_record":
            verified = case in {"reader_api", "failed_install", "writer_pin", "failed_record"}
            assert records[-1][1]["service_restore_verified"] is verified
            if verified:
                assert pin == prior and current.read_bytes() == original and not journal.managed(current)
                assert run == ("old" if case == "reader_api" else "restored")
    if case in {"stopped_candidate_revision", "stopped_candidate_projection"}:
        assert [op for op, _ in calls] == ["restart", "stop", "start", "stop"]
        assert journal.managed(current) and (work / "retained-original-signals.jsonl").read_bytes() == original
    if case in {"reader_timeout", "stop_timeout", "stop_owner", "stopped_modes", "stopped_orders", "pin_unknown",
                "stopped_revision"}:
        assert calls == [("restart", deploy.PUBLIC)] + ([] if case == "reader_timeout" else [("stop", deploy.ENGINE)])
    if case in {"success", "cold_success", "accepted_record", "writer_timeout", "unconfirmed_start", "advanced", "lost_backup",
                "new_run_missing", "taken_over", "other_head", "other_public"}:
        assert calls == [("restart", deploy.PUBLIC), ("stop", deploy.ENGINE), ("start", deploy.ENGINE)]
        with journal.open_paper_journal(current) as stream:
            assert stream.read() == original + (extra if case == "advanced" else b"")
        assert (work / "retained-original-signals.jsonl").read_bytes() == original
