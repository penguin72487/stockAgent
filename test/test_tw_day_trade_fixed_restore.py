import hashlib
import json

import pytest

from scripts import audit_tw_day_trade_fixed_restore as fixed
from stockagent.live import paper_journal, paper_recovery, tw_day_trade_service_sync as sync


def test_d_adoption_uses_the_same_operations_inode_for_link_and_exchange(tmp_path, monkeypatch):
    from pathlib import Path
    from scripts import prepare_tw_day_trade_d_adoption as adopt
    from scripts.promote_tw_day_trade_replay import _exchange_directories

    live = tmp_path / "live"
    logical = tmp_path / "artifacts/operations"
    backing = tmp_path / "service_data/operations"
    for folder in (live, logical / "scope", backing / "scope"):
        folder.mkdir(parents=True)
    alias = backing / "scope/candidate"
    target = logical / "scope/candidate"
    samefile = Path.samefile
    original = adopt._mount_id
    assert adopt.atomic_candidate_path(live, target, repo_root=tmp_path) == target
    # Equal devices with different bind-mount ids. Neither a separate copy nor
    # a renamed/replaced subdirectory is an authorized rollback location.
    monkeypatch.setattr(adopt, "_mount_id", lambda path: 77 if path.is_relative_to(logical) else 19)
    with pytest.raises(ValueError, match="verified same-mount"):
        adopt.atomic_candidate_path(live, target, repo_root=tmp_path)
    monkeypatch.setattr(Path, "samefile", lambda p,q: (p,q)==(logical,backing) or samefile(p,q))
    with pytest.raises(ValueError, match="parent differs"):
        adopt.atomic_candidate_path(live, target, repo_root=tmp_path)
    def bind(p,q):
        if p.is_relative_to(logical):
            p = backing / p.relative_to(logical)
        if q.is_relative_to(logical):
            q = backing / q.relative_to(logical)
        return samefile(p,q)
    monkeypatch.setattr(Path, "samefile", bind)
    assert adopt.atomic_candidate_path(live, target, repo_root=tmp_path)==alias
    target.mkdir()
    alias.mkdir()
    (live / "original").write_bytes(b"prior")
    (alias / "new").write_bytes(b"verified")
    chosen = adopt.atomic_candidate_path(live, target, repo_root=tmp_path)
    assert chosen==alias and original(live)==original(chosen)
    _exchange_directories(live, chosen)
    assert (live / "new").read_bytes()==b"verified" and (alias / "original").read_bytes()==b"prior"


def test_d_adoption_rejects_redirected_parent_and_nested_mount(tmp_path, monkeypatch):
    from scripts import prepare_tw_day_trade_d_adoption as adopt
    live, work = tmp_path / "live", tmp_path / "work"
    live.mkdir()
    work.mkdir()
    link = tmp_path / "alias"
    link.symlink_to(work, target_is_directory=True)
    with pytest.raises(ValueError, match="unredirected"):
        adopt.atomic_candidate_path(live, link / "target", repo_root=tmp_path)
    target = work / "target"
    target.mkdir()
    monkeypatch.setattr(adopt, "_mount_id", lambda p: int(p==target))
    with pytest.raises(ValueError, match="cannot exchange"):
        adopt.atomic_candidate_path(live, target, repo_root=tmp_path)
    assert not list(live.iterdir())


def test_direct_D_admission_uses_pinned_prior_observed_demand_but_not_stale_refs(tmp_path):
    from scripts.verify_tw_day_trade_d_restore import _prior_carrier_admission
    capture=tmp_path/"capture.json"
    capture.write_bytes(b"capture")
    sha=hashlib.sha256(capture.read_bytes()).hexdigest()
    assert _prior_carrier_admission(capture,sha)==512<<20
    ref=tmp_path/"D-published.json"
    data={"archive_bytes":7<<30, "archive_sha256":"b"*64, "capture_sha256":sha}
    ref.write_text(json.dumps(data))
    assert _prior_carrier_admission(capture,sha)==7<<30
    for changed in ({"capture_sha256":"wrong"},{"archive_bytes":-1},{"archive_bytes":True},{"archive_sha256":"missing"}):
        ref.write_text(json.dumps({**data,**changed}))
        with pytest.raises(ValueError):
            _prior_carrier_admission(capture,sha)
    ref.unlink()
    sealed=tmp_path/"sealed-private-carrier.json"
    sealed.write_text(json.dumps({**data,"contract":"fixed_private_carrier_not_D_publication_v1","D_reference_available":False}))
    assert _prior_carrier_admission(capture,sha)==7<<30
    sealed.write_text(json.dumps({**data,"D_reference_available":True}))
    with pytest.raises(ValueError):
        _prior_carrier_admission(capture,sha)


def paper_fixture(tmp_path):
    dense = tmp_path / "dense"
    dense.mkdir()
    root = tmp_path / "paper"
    root.mkdir()
    signals = b'{"date":"2026-11-20","row":-0.0}\n' * 4096
    recent = b'{"date":"2026-11-23","row":null}\n'
    path = dense / "signals.jsonl"
    path.write_bytes(signals + recent)
    paper_journal.stage_sparse_signal_journal(
        path, root / "signals.jsonl", sealed_prefix_bytes=len(signals),
        expected_generation=paper_journal._generation(path.stat()),
    )
    for name in paper_journal.FILENAMES[1:]:
        (root / name).write_bytes(b"{}\n")
    paper_journal.publish_snapshot(root / "orders.jsonl", operation="seed")
    status = dict(engine_run_id="run", state_revision=18, content_revision=11,
                  simulation_only=True, production_order_possible=False)
    for name in fixed.PROJECTIONS:
        (root / name).write_text(json.dumps({**status, "dashboard_content_revision": 11}))
    marker = dict(status, schema_version=sync.SERVICE_SYNC_SCHEMA_VERSION,
                  ledger_integrity_ready=True, projection_generations=sync.paper_projection_generations(root),
                  journal_generations=sync.paper_journal_generations(root),
                  durability_ack=dict(contract=sync.SERVICE_SYNC_DURABLE_ACK_CONTRACT, commit_id="fixture"))
    (root / fixed.MARKERS[0]).write_text(json.dumps(marker))
    sig = list(paper_journal._generation((root / fixed.MARKERS[0]).stat()))
    (root / fixed.MARKERS[1]).write_text(json.dumps(dict(status, schema_version=1,
        marker_generation=sig, durability_ack=marker["durability_ack"])))
    return root, signals + recent


def test_fixed_capture_releases_projections_before_complete_readback(tmp_path):
    root, logical = paper_fixture(tmp_path)
    snapshot = fixed.capture(root)
    members = paper_recovery.inventory(root)
    (root / "state.json").write_text('{"newer_projection":true}')
    captured = tmp_path / "captured"
    evidence = fixed.stage(root, captured, snapshot, members)
    assert snapshot[0]["state_revision"] == 18
    assert (captured / "state.json").read_bytes() == snapshot[1]["state.json"][2]
    assert evidence["signal_logical_sha256"] == hashlib.sha256(logical).hexdigest()
    assert (captured / "signals.jsonl").stat().st_blocks == 0
    archive, resolved = tmp_path / "pack", tmp_path / "resolved"
    manifest = paper_recovery.prepare_archive(captured, archive)
    root.rename(tmp_path / "live-name-no-longer-present")
    readback, layouts = fixed.independent_readback(captured, archive, resolved)
    assert readback["verified_files"] == len(manifest["files"])
    assert layouts["signals.jsonl"]["head_sha256"] == evidence["source_pointers"]["signals.jsonl"]["head"]["sha256"]
    with paper_journal.open_paper_journal(resolved / "signals.jsonl") as stream:
        assert stream.read() == logical
    with paper_journal.open_paper_journal(resolved / "orders.jsonl") as stream:
        assert stream.read() == b"{}\n"


def test_fixed_capture_never_accepts_journal_from_newer_commit(tmp_path):
    root, _ = paper_fixture(tmp_path)
    bound = fixed.capture(root)
    with (root / "fills.jsonl").open("ab") as stream:
        stream.write(b'{"subsequent_commit":true}\n')
    with pytest.raises(OSError, match="no longer matches captured commit"):
        fixed.stage(root, tmp_path / "captured", bound, paper_recovery.inventory(root))


@pytest.mark.parametrize('transition', ['appeared', 'rewritten', 'removed'])
def test_fixed_capture_rejects_changed_broker_wal_before_large_signal_scan(tmp_path, monkeypatch, transition):
    root, _ = paper_fixture(tmp_path)
    wal = root / fixed.BROKER_MEMBERS[1]
    if transition != 'appeared':
        wal.write_bytes(b'old fixture WAL')
    inventory = paper_recovery.inventory(root)
    bound = fixed.capture(root)
    if transition == 'removed':
        wal.unlink()
    else:
        wal.write_bytes(b'newer fixture WAL with a different byte count')
    monkeypatch.setattr(paper_recovery, '_logical_signal_hash', lambda *a, **k: pytest.fail('unnecessary historical read'))
    stage = tmp_path / 'capture'
    with pytest.raises(OSError, match='broker SQLite changed.*-wal'):
        fixed.stage(root, stage, bound, inventory)
    assert not stage.exists()


def test_fixed_commit_rejects_sqlite_pair_that_changes_inside_short_read(tmp_path, monkeypatch):
    root, _ = paper_fixture(tmp_path)
    (root / fixed.BROKER_DB).write_bytes(b"original database bytes")
    wal = root / fixed.BROKER_MEMBERS[1]
    wal.write_bytes(b"original WAL")
    snapshot = fixed._broker_snapshot

    def racing_read(directory):
        captured = snapshot(directory)
        wal.write_bytes(b"a later WAL generation")
        return captured

    monkeypatch.setattr(fixed, "_broker_snapshot", racing_read)
    with pytest.raises(OSError, match="broker SQLite changed.*-wal"):
        fixed.capture(root, attempts=1, freeze_broker=True)


def _independent_clone_fixture(tmp_path):
    root, logical = paper_fixture(tmp_path)
    (root / "preopen_readiness.json").write_text('{"ready":false}')
    (root / "opening_signal_latency.jsonl").write_text('{"seconds":2}\n')
    bound = fixed.capture(root)
    staged = tmp_path / "staged"
    source = fixed.stage(root, staged, bound, paper_recovery.inventory(root))
    evidence = {**source, "contract": "fixed_committed_paper_restore_v1", "staged": str(staged),
                "fence": bound[0], "exact_complete_original_commit_captured": True}
    pack = tmp_path / "pack"
    archive = paper_recovery.prepare_archive(staged, pack, fixed_signal_capture=evidence)
    return root, logical, bound, archive, evidence


def test_compact_d_clone_retains_new_observations_without_new_ledger_rows(tmp_path):
    from scripts import prepare_tw_day_trade_d_adoption as adopt

    root, logical, bound, archive, evidence = _independent_clone_fixture(tmp_path)
    (root / "preopen_readiness.json").write_text('{"ready":true,"observed_after_D":true}')
    report = root / "opening_audits/2026-12-07/latest.json"
    report.parent.mkdir(parents=True)
    report.write_text('{"audit":"new"}')
    target = tmp_path / "candidate"
    progress = []
    manifest, _ = adopt.live_member_manifest(root, archive, evidence, bound, progress=progress.append)
    assert progress[0]["new_nonfinancial_observations"] == ["opening_audits/2026-12-07/latest.json"]
    proof = paper_recovery.clone_candidate(root, target, manifest,
        verified_detached_signal=evidence["source_pointers"]["signals.jsonl"])
    assert proof["signal_detached_from_verified_D"]
    assert not (target / "signals.jsonl").samefile(root / "signals.jsonl")
    assert not (target / "orders.jsonl").samefile(root / "orders.jsonl")
    assert (target / "signals.jsonl").stat().st_blocks == 0
    assert (target / "opening_signal_latency.jsonl").samefile(root / "opening_signal_latency.jsonl")
    assert (target / report.relative_to(root)).read_bytes() == report.read_bytes()
    assert (target / "preopen_readiness.json").read_bytes() == (root / "preopen_readiness.json").read_bytes()
    assert paper_recovery.rebind_fixed_restore(target, archive, evidence["source_pointers"])
    with paper_journal.open_paper_journal(target / "signals.jsonl") as stream:
        assert stream.read() == logical
    paper_recovery.validate_shared_observations(root, target, proof)
    (root / "opening_signal_latency.jsonl").write_text('{"seconds":5}\n')
    with pytest.raises(OSError, match="changed a shared observation"):
        paper_recovery.validate_shared_observations(root, target, proof)


def test_compact_d_clone_rejects_changed_financial_files_and_unknown_new_members(tmp_path):
    from scripts import prepare_tw_day_trade_d_adoption as adopt

    root, _, bound, archive, evidence = _independent_clone_fixture(tmp_path)
    capture = lambda: adopt.live_member_manifest(root, archive, evidence, bound, progress=lambda _: None)
    stray = root / "opening_audits/2026-12-07/unbound.json"
    stray.parent.mkdir(parents=True)
    stray.write_text('{"unbound":true}')
    with pytest.raises(ValueError, match="file membership differs"):
        capture()
    stray.unlink()
    # Same size, valid pathname, wrong bytes: stat checks alone would allow it.
    (root / "opening_signal_latency.jsonl").write_text('{"seconds":3}\n')
    manifest, _ = capture()
    with pytest.raises(ValueError, match="shared rollback member differs from independent D"):
        paper_recovery.clone_candidate(root, tmp_path / "candidate", manifest,
            verified_detached_signal=evidence["source_pointers"]["signals.jsonl"])
    newer = {**bound[0], "journals": {**bound[0]["journals"], "orders.jsonl": [0] * 5}}
    with pytest.raises(ValueError, match="formal journal generation no longer matches"):
        adopt.live_member_manifest(root, archive, evidence, (newer, *bound[1:]), progress=lambda _: None)


@pytest.mark.parametrize("claims_pair", [False, True])
def test_compact_d_adoption_rejects_unpaired_sqlite_even_with_good_integrity(tmp_path, monkeypatch, claims_pair):
    from scripts import prepare_tw_day_trade_d_adoption as adopt

    (tmp_path / "restored.json").write_text(json.dumps({
        "state": "independent_D_restore_verified_temporary_tree_released",
        "original_modified": False, "broker_orders": 0, "ref": "unpaired-archive",
        "runtime": {"complete_mode_values_verified": True},
        "broker_sqlite": {"integrity_verified": True, "nonempty_tables": [],
                          "same_paper_commit_capture_verified": claims_pair},
    }))
    monkeypatch.setattr(adopt.independent, "_from_d", lambda _: (None, {}, {"fence": {}}))
    target = tmp_path / "must-not-be-created"
    with pytest.raises(ValueError, match="captured with the paper commit|no paired SQLite capture"):
        adopt.prepare(tmp_path, {}, "batch", restore=tmp_path, target=target, progress=lambda _: None)
    assert not target.exists()


def test_d_adoption_reads_the_hashed_inline_paper_export(tmp_path, monkeypatch):
    from scripts import prepare_tw_day_trade_d_adoption as adopt

    state = {"simulation_only": True, "production_order_possible": False, "modes": {"x": {}}}
    exported = tmp_path / "isolated-engine.state.json"
    exported.write_text(json.dumps(state))
    proof_path = tmp_path / "restored.json"
    proof = {"state": "independent_D_restore_verified_temporary_tree_released",
        "original_modified": False, "broker_orders": 0, "ref": "paired",
        "runtime": {"complete_mode_values_verified": True, "state_export": {
            "representation": "standalone_complete_inline_json",
            "sha256": hashlib.sha256(exported.read_bytes()).hexdigest()}},
        "broker_sqlite": {"integrity_verified": True, "nonempty_tables": [],
                          "same_paper_commit_capture_verified": True}}
    proof_path.write_text(json.dumps(proof))
    monkeypatch.setattr(adopt.independent, "_from_d", lambda _: (None, {}, {"fence": {"broker_sqlite": True}}))
    assert adopt.load_independent_before_image(tmp_path)[3] == state
    exported.write_text(json.dumps(state | {"production_order_possible": True}))
    with pytest.raises(ValueError, match="snapshot changed"):
        adopt.load_independent_before_image(tmp_path)
    proof["runtime"]["state_export"]["sha256"] = hashlib.sha256(exported.read_bytes()).hexdigest()
    proof_path.write_text(json.dumps(proof))
    with pytest.raises(ValueError, match="paper-only state"):
        adopt.load_independent_before_image(tmp_path)


def test_retry_reuses_only_complete_signal_bytes_of_the_same_head_and_inode(tmp_path, monkeypatch):
    root, logical = paper_fixture(tmp_path)
    bound = fixed.capture(root)
    inventory = paper_recovery.inventory(root)
    evidence = fixed.stage(root, tmp_path/"first", bound, inventory)
    receipt = {**evidence, "contract":"fixed_committed_paper_restore_v1", "source":str(root),
               "fence":bound[0], "exact_complete_original_commit_captured":True,
               "original_live_ledger_modified":False}
    original_hash = paper_recovery._logical_signal_hash
    calls = []
    def scan(*args, **kwargs):
        calls.append(True)
        return original_hash(*args, **kwargs)
    monkeypatch.setattr(paper_recovery, "_logical_signal_hash", scan)
    retry = fixed.stage(root,tmp_path/"retry",bound,inventory,prior_signal_capture=receipt)
    assert not calls and retry["reused_signal_sha_from_exact_unchanged_generation"]
    assert retry["signal_logical_sha256"] == hashlib.sha256(logical).hexdigest()
    bad = {**receipt, "fence":{**bound[0],"journals":{**bound[0]["journals"],"signals.jsonl":[0]*5}}}
    copy = fixed.stage(root,tmp_path/"not_same",bound,inventory,prior_signal_capture=bad)
    assert calls == [True] and not copy["reused_signal_sha_from_exact_unchanged_generation"]


def test_physical_restore_reads_committed_sqlite_wal_without_original_shm(tmp_path):
    import sqlite3
    from contextlib import closing
    from scripts.verify_tw_day_trade_d_restore import _sqlite_readback

    root, _ = paper_fixture(tmp_path)
    shm = root / paper_recovery.BROKER_WAL_INDEX
    db = shm.with_name(shm.name.removesuffix("-shm"))
    wal = db.with_name(db.name+"-wal")
    with closing(sqlite3.connect(db)) as writer:
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("CREATE TABLE meta(key)")
        writer.executemany("INSERT INTO meta VALUES (?)",[(k,) for k in ("schema","account","journal_id")])
        for table in ("intents","fills","events","broker_first_routes","broker_first_cancels"):
            writer.execute(f"CREATE TABLE {table}(id)")
        writer.commit()
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        writer.execute("INSERT INTO intents VALUES (1)")
        writer.commit()
        source = paper_recovery.inventory(root)
        assert shm.is_file() and wal.name in source["files"] and shm.name not in source["files"]
        staged = tmp_path/"fixed-capture"
        bound = fixed.capture(root, freeze_broker=True)
        original_wal = wal.read_bytes()
        writer.execute("INSERT INTO intents VALUES (2)")
        writer.commit()
        evidence = fixed.stage(root,staged,bound,source)
        assert not (staged/shm.name).exists()
        assert (staged/wal.name).read_bytes() == original_wal != wal.read_bytes()
        pack = tmp_path/"fixed-pack"
        capture = {
            **evidence,"fence":bound[0],"contract":"fixed_committed_paper_restore_v1",
            "durability_ack":bound[2]["durability_ack"],
            "exact_complete_original_commit_captured":True,"staged":str(staged),
        }
        manifest = paper_recovery.prepare_archive(staged,pack,fixed_signal_capture=capture)
        fixed.verify_manifest_binding(manifest,capture,staged)
        from copy import deepcopy
        crossed = deepcopy(capture)
        crossed["fence"]["broker_sqlite"]["state_revision"] += 1
        with pytest.raises(ValueError,match="SQLite cohort"):
            fixed.verify_manifest_binding(manifest,crossed,staged)
    restored = tmp_path/"separate"
    paper_recovery.restore_archive(pack,restored)
    assert _sqlite_readback(restored,manifest) == {"present":True,"integrity_verified":True,
        "wal_retained":True,"original_wal_index_not_required":True,"nonempty_tables":["intents"]}
    with closing(sqlite3.connect((restored/db.name).as_uri()+"?mode=ro",uri=True)) as recovered:
        assert recovered.execute("SELECT id FROM intents ORDER BY id").fetchall() == [(1,)]


def test_temporary_budget_prices_the_verified_capture_not_the_live_mirror(tmp_path):
    root,_=paper_fixture(tmp_path)
    live=paper_recovery.inventory(root)
    budget=fixed.fixed_restore_budget(live)
    assert budget["live_signal_tail_bytes"]>0 and budget["archive_and_runtime_verified"] is False
    assert budget["live_stored_bytes"]-budget["fixed_stored_estimate_bytes"]==budget["live_signal_tail_bytes"]
    staged=tmp_path/"detached"
    fixed.stage(root,staged,fixed.capture(root),live)
    actual=paper_recovery.inventory(staged)
    # Rebinding small JSON head metadata can change its encoded length, but
    # the physical raw-tail bytes are not duplicated in the independent copy.
    assert abs(actual["stored_bytes"]-budget["fixed_stored_estimate_bytes"]) < 4096
    assert (staged/"signals.jsonl").stat().st_blocks==0
    assert budget["independent_restore_growth_bytes"]>=actual["stored_bytes"]
    del live["files"]["signals.jsonl"]["stored_offset"]
    with pytest.raises(ValueError,match="bound signal"):
        fixed.fixed_restore_budget(live)


@pytest.mark.parametrize("tmpfs_free,memory_gib,growth,accepted", [
    (44, 76, None, True), (44, 56, None, False), (44, 76, 45, False),
    (8, 36, None, True), (44, 55, 36, True), (44, 40, 36, False),
])
def test_ram_carrier_keeps_service_reserve_and_enforces_actual_tmpfs_quota(
        tmp_path, monkeypatch, tmpfs_free, memory_gib, growth, accepted):
    from pathlib import Path
    from types import SimpleNamespace
    from scripts import verify_tw_day_trade_d_restore as job
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    def read(path):
        if path == Path("/proc/self/mountinfo"):
            return "6 5 0:3 / /dev/shm rw - tmpfs tmpfs rw,noswap\n"
        assert path == Path("/proc/meminfo")
        return f"MemAvailable: {memory_gib << 20} kB\n"

    monkeypatch.setattr(Path, "read_text", read)
    monkeypatch.setattr(job.shutil, "disk_usage", lambda path: SimpleNamespace(free=tmpfs_free << 30))
    requested = (growth << 30) if growth is not None else None
    if accepted:
        assert job._ram_admission(tmp_path, requested)["growth_bound"] == (growth or tmpfs_free) << 30
    else:
        with pytest.raises(CapacityDeferred, match="private_paper_restore_memory"):
            job._ram_admission(tmp_path, requested)


@pytest.mark.parametrize("drift", [None, "wrong_sha", "changed_after_decode"])
def test_native_d_stream_requires_exact_bytes_and_unchanged_d_identity(tmp_path, monkeypatch, drift):
    from scripts import verify_tw_day_trade_d_restore as job
    from stockagent.data_sync import windows_cold_io

    original = tmp_path/"D-physical-file"
    original.write_bytes(b"cold original")
    ref = {"archive_bytes": original.stat().st_size, "archive_sha256":
           hashlib.sha256(original.read_bytes()).hexdigest() if drift != "wrong_sha" else "0" * 64}
    monkeypatch.setattr(job, "_check_d_primary_mount", lambda _: None)
    monkeypatch.setattr(windows_cold_io, "windows_path", lambda _: "D-physical")
    monkeypatch.setattr(windows_cold_io, "binary_reader", lambda path, **_: path.open("rb"))

    def restore():
        with job._native_d_spool(original, ref, tmp_path, lambda *a, **kw: None) as staged:
            assert staged != original and staged.read_bytes() == original.read_bytes()
            if drift == "changed_after_decode":
                original.write_bytes(b"different carrier")

    if drift is not None:
        with pytest.raises((OSError, ValueError), match="physical D carrier"):
            restore()
    else:
        restore()


def test_physical_D_reader_rejects_an_unrelated_ref_and_uses_no_live_file(tmp_path,monkeypatch):
    from contextlib import nullcontext
    from scripts import verify_tw_day_trade_d_restore as job
    from stockagent.data_sync import packed_snapshots as packed
    from stockagent.data_sync import packed_sqlite_delta
    from stockagent.data_sync.dataset_migration import private_history_root
    root,_=paper_fixture(tmp_path)
    source=tmp_path/"staged"
    bound=fixed.capture(root)
    captured=fixed.stage(root,source,bound,paper_recovery.inventory(root))
    receipt={**captured,"contract":"fixed_committed_paper_restore_v1","source":str(root),"staged":str(source),
             "fence":bound[0],"durability_ack":bound[2]["durability_ack"],"exact_complete_original_commit_captured":True,
             "original_live_ledger_modified":False}
    bundle=tmp_path/"archive"
    manifest=paper_recovery.prepare_archive(source,bundle,fixed_signal_capture=receipt)
    work=tmp_path/"receipts"
    work.mkdir()
    job.atomic_write_json(work/"capture.json",receipt)
    store=tmp_path/"independent"
    packed.initialize_packed_layout(store,node_id="offline")
    private=private_history_root(store,{"private_history":{"enabled":True,"relative_root":".local-state/private-history",
        "shared_export":False,"nas_export":False,"source_retirement":False}})
    monkeypatch.setattr(job,"_private_store",lambda:private)
    monkeypatch.setattr(job,"_check_d_primary_mount",lambda _:None)
    monkeypatch.setattr(job.TradingPriorityGuard,"check",lambda self:None)
    monkeypatch.setattr(job.physical,"PRIVATE",private)
    monkeypatch.setattr(packed,"_check_native_pack_read_authority",lambda _:None)
    writes=[]
    sealed_waits=[]
    staging=[]
    def writer(size,**kw):
        writes.append(size)
        if kw.get("preserve_work_seconds"):
            sealed_waits.append((size,kw["capacity_wait_seconds"],kw["preserve_work_seconds"]))
        return nullcontext(0)
    monkeypatch.setattr(job,"_publication_write_admission",writer)
    monkeypatch.setattr(job.physical,"_native_write_admission",lambda path:writer)
    monkeypatch.setattr(packed_sqlite_delta,"tmpfs_stage",lambda size:(staging.append(size),tmp_path)[1])
    def no_second_staging_copy(*args,**kwargs):
        pytest.fail("verified private carrier should go directly into D CAS")
    monkeypatch.setattr(packed,"_copy_publication_blob",no_second_staging_copy)
    monkeypatch.setattr(packed,"_land_external_blob",no_second_staging_copy)
    monkeypatch.setattr(packed,"_publication_staging_root",no_second_staging_copy)
    ref=job._publish(work,bundle,manifest,receipt,lambda *a,**kw:None)
    assert manifest["archive_bytes"] in writes and staging==[17<<20] and (work/"D-published.json").is_file()
    assert any(size==manifest["archive_bytes"] and short==120 and 120<=cap<=600 for size,short,cap in sealed_waits)
    sealed=json.loads((work/"sealed-private-carrier.json").read_bytes())
    assert sealed["D_reference_available"] is False and sealed["archive_sha256"]==ref["archive_sha256"]
    root.rename(tmp_path/"offline-source")
    source.rename(tmp_path/"offline-staged")
    bundle.rename(tmp_path/"offline-local-carrier")
    pack,m,c=job._from_d(ref)
    result=paper_recovery.restore_archive_file(pack,m,tmp_path/"recovered",workers=2,filesystem_commit=True)
    assert result["verified_files"]==len(m["files"]) and c["durability_ack"]==receipt["durability_ack"]
    assert paper_recovery.rebind_fixed_restore(tmp_path/"recovered",m,c["source_pointers"])
    with pytest.raises(ValueError):
        job._from_d(dict(ref,capture_sha256="0"*64))


def test_interrupted_capture_can_resume_but_requires_every_staged_member(tmp_path):
    root, _ = paper_fixture(tmp_path)
    (root / "sample.json").write_text("first")
    bound = fixed.capture(root)
    stage = tmp_path / "stage"
    contents = fixed.stage(root, stage, bound, paper_recovery.inventory(root))
    receipt = {"contract": "fixed_committed_paper_restore_v1", "source": str(root),
               "fence": bound[0], **contents}
    checked = fixed.verify_resumable_capture(root, stage, receipt)
    assert len(checked["files"]) == contents["captured_members"]
    (stage / "sample.json").write_text("other")
    with pytest.raises(ValueError, match="member metadata differs|member bytes differ"):
        fixed.verify_resumable_capture(root, stage, receipt)


def test_join_paper_recovery_requires_disjoint_dates_modes_ids_and_signed_shares():
    from scripts.check_tw_day_trade_recovery_scopes import partition
    first=("2026-11-27","a","pid","2330",-1000)
    second=("2026-12-04","a","pid2","2330",1000)
    assert partition([first,second],[[first],[second]])==2
    for rows in ([[first],[first]],[[first]],[[first],[(*second[:-1],-1000)]],
                 [[first],[("2026-11-27",*second[1:])]],[[first],[(*second[:-1],True)]]):
        with pytest.raises(ValueError):
            partition([first,second],rows)
    changed=(*first[:-1],1000)
    with pytest.raises(ValueError,match="overlapping"):
        partition([first,changed],[[first],[changed]])


def test_open_scope_uses_the_original_taipei_entry_date():
    from scripts.check_tw_day_trade_recovery_scopes import _positions
    pos={"entry_at":"2026-12-04T01:01:00+00:00","session_date":"2026-12-04","symbol":"2330","signed_shares":-1000}
    mode={"unit":{"positions":{"id":pos}}}
    assert _positions(mode)==[("2026-12-04","unit","id","2330",-1000)]
    for clock in ("2026-12-03T01:01:00+00:00","2026-12-04T09:01:00"):
        pos["entry_at"]=clock
        with pytest.raises(ValueError,match="original entry clock"):
            _positions(mode)


@pytest.mark.parametrize("drift", [None, "sqlite", "journal", "pending_order"])
def test_d_scope_rebind_distinguishes_heartbeat_from_financial_drift(tmp_path, drift):
    from copy import deepcopy
    from scripts.check_tw_day_trade_recovery_scopes import _require_live_d_match, close

    state = {"modes": {"market": {"current_eligibility_coverage": 0, "positions": {}}}}
    next_state = deepcopy(state)
    next_state["modes"]["market"]["current_eligibility_coverage"] = 1
    fence = {"state_revision": 18, "journals": {"fills.jsonl": [1, 2, 3]},
             "broker_sqlite": {"members": {fixed.BROKER_DB: {"size": 2, "sha256": "expected"}}}}
    newest = dict(deepcopy(fence), state_revision=19)
    if drift == "sqlite":
        newest["broker_sqlite"]["members"][fixed.BROKER_DB]["sha256"] = "new bytes"
    elif drift == "journal":
        newest["journals"]["fills.jsonl"][2] += 1
    elif drift == "pending_order":
        # The narrow position fingerprint alone would not catch this.
        next_state["modes"]["market"]["pending_entry_orders"] = {"id": {"status": "working"}}
        assert close.book_fingerprint(next_state) == close.book_fingerprint(state)
    verify = lambda: _require_live_d_match(tmp_path, close.book_fingerprint(state), newest, next_state,
                                          {"source": str(tmp_path), "fence": fence}, state)
    if drift is None:
        verify()
    else:
        with pytest.raises(ValueError, match="independently restored D generation"):
            verify()


def test_sealed_handoff_only_retries_the_proven_storage_refusal(tmp_path):
    from scripts.verify_tw_day_trade_d_restore import handoff_state
    path=tmp_path/"progress.json"
    path.write_text('{"phase":"packing"}')
    assert handoff_state(tmp_path)=="wait"
    complete={"phase":"not_accepted","error_type":"CapacityDeferred","original_modified":False,
              "D_reference_available":False}
    path.write_text(json.dumps(complete))
    assert handoff_state(tmp_path)=="retry_sealed"
    for change in ({"error_type":"ValueError"},{"original_modified":True},{"D_reference_available":None}):
        path.write_text(json.dumps(dict(complete,**change)))
        with pytest.raises(ValueError):
            handoff_state(tmp_path)
    (tmp_path/"D-published.json").write_text("{}")
    assert handoff_state(tmp_path)=="original_published"
def test_verified_legacy_scratch_only_unlinks_exact_unreferenced_names(tmp_path, monkeypatch):
    from scripts import retire_verified_paper_restore_scratch as retire
    from stockagent.live import paper_recovery

    import hashlib
    import json
    import stat

    old = tmp_path / "artifacts/operations/old"
    work = tmp_path / "artifacts/operations/current"
    old.mkdir(parents=True, mode=0o700)
    work.mkdir(mode=0o700)
    source = old / "restored-ledger"
    source.mkdir(mode=0o700)
    (source / "ordinary").write_bytes(b"restore")
    (source / paper_recovery.BROKER_WAL_INDEX).write_bytes(b"retained legacy index")
    legacy = paper_recovery.inventory(source)
    index = source / paper_recovery.BROKER_WAL_INDEX
    st = index.lstat()
    legacy["files"][index.name] = dict(size=st.st_size, mode=stat.S_IMODE(st.st_mode),
        mtime_ns=st.st_mtime_ns, generation=list(paper_recovery._source_stat(st)))
    digest = hashlib.sha256(json.dumps({"files": legacy["files"], "directories": []},
                                       sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    (old / "D-restore-verified.json").write_text(json.dumps({
        "restored_inode_inventory_sha256": digest, "recovered": {"verified_files": 2},
        "snapshot_id": "old", "manifest_sha256": "pinned", "archive_sha256": "archive", "archive_bytes": 10,
    }))
    preview = work / "accounting.json"
    preview.write_text(json.dumps({"positions": 458, "live_financial_content_verified_against_D": True,
        "unrouted_batch_verified": True, "ledger_modified": False,
        "accounting_preview": {"modes": {str(i): {} for i in range(6)}}}))
    store = tmp_path / "cold"
    store.mkdir()
    pack = store / "retained"
    pack.write_bytes(b"retained D")
    monkeypatch.setattr(retire, "ROOT", tmp_path)
    monkeypatch.setattr(retire, "OLDER", old)
    monkeypatch.setattr(retire, "SOURCE", source)
    monkeypatch.setattr(retire, "COMMON_OWNER", tmp_path / "owner.lock")
    monkeypatch.setattr(retire.restore, "_private_store", lambda: store)
    monkeypatch.setattr(retire, "_archive", lambda *_: ("exact_archive", pack))
    monkeypatch.setattr(retire, "_backup_bytes", lambda *_: None)
    monkeypatch.setattr(retire, "offline_service_identity", lambda: {"paper": 1})
    monkeypatch.setattr(retire, "windows_c_available_bytes", lambda: 500)
    monkeypatch.setattr(retire.paper_candidate_stream, "retain", lambda *_: {"pin_path": "retained_pin"})
    monkeypatch.setattr(retire.paper_candidate_stream, "restore_pin", lambda *_: None)
    monkeypatch.setattr(retire, "_reference_gate", lambda *_: None)

    assert retire.retire(work, preview)["state"] == "eligible"
    new_name = source / "unknown"
    new_name.write_bytes(b"not in the recovery")
    with pytest.raises(ValueError, match="inode inventory"):
        retire.retire(work, preview, apply=True)
    assert new_name.read_bytes() == b"not in the recovery"
    new_name.unlink()
    result = retire.retire(work, preview, apply=True)
    assert result["state"] == "retired_exact_C_scratch"
    assert result["reclaimed_allocated_bytes"] > 0 and result["protected_services_unchanged"]
    assert not source.exists() and pack.read_bytes() == b"retained D"
    assert (old / "D-restore-verified.json").exists()
