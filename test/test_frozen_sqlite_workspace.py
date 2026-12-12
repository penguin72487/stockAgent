from contextlib import closing
import hashlib
import random
import shutil
import sqlite3
import zipfile

import pytest

from stockagent.data_sync import frozen_sqlite_workspace as blocks, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json


def _stage(registry, number):
    stage = registry / (f"{number:016x}-" + f"{number:032x}") / "sqlite-snapshots" / ("sqlite-" + f"{number:032x}")
    stage.mkdir(parents=True)
    return stage


def _seal(stage):
    path = stage / blocks.DATABASE
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("delete",)
        assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
    proof = {"contract": "sqlite_backup_api_consistent_state_v1",
             "destination_connections_closed": True, "raw_main_wal_shm_byte_copy": False,
             "snapshot_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
             "snapshot_bytes": path.stat().st_size}
    atomic_write_json(stage / "snapshot.json", proof)
    atomic_write_json(stage / "backup-intent.json", {"source_relative": "private/tasks.sqlite"})
    return proof


def _bind(stage, proof, release):
    saved = blocks.binding(stage, proof, release, original_dataset="original",
                           original_snapshot=stage.name, original_manifest_sha256="a" * 64)
    atomic_write_json(blocks.pointer(stage), saved, durable=True)


@pytest.mark.parametrize('damaged',[False,True])
def test_sealed_alternate_sqlite_encoding_retires_only_when_members_match(tmp_path, monkeypatch, damaged):
    from stockagent.data_sync import local_migration_window, materialized_cache
    source = tmp_path/'source'
    source.mkdir()
    database = source/blocks.DATABASE
    with closing(sqlite3.connect(database)) as db, db:
        db.execute('CREATE TABLE original (value INTEGER)')
        db.execute('INSERT INTO original VALUES (2330)')
    proof = {**_seal(source),'source_relative':'private/tasks.sqlite'}
    atomic_write_json(source/'snapshot.json',proof)
    cold = tmp_path/'D'
    dataset = 'original-state-12b4fae75521'
    fixed = packed.publish_packed_snapshot(cold,dataset,source,node_id='test',metadata={
        'role':'private_consistent_sqlite_state','source_relative':proof['source_relative'],
        'shared_export':'false','nas_export':'false'})
    frozen = {'dataset':dataset,'snapshot_id':fixed.manifest['snapshot_id'],
              'manifest_sha256':fixed.manifest_sha256,'consistent_state':proof}
    scratch = tmp_path/'new.zip'
    with zipfile.ZipFile(scratch,'w',compression=zipfile.ZIP_DEFLATED) as archive:
        data = database.read_bytes()
        archive.writestr(blocks.DATABASE, data[:-1]+b'x' if damaged else data)
        archive.write(source/'snapshot.json','snapshot.json')
    digest = hashlib.sha256(scratch.read_bytes()).hexdigest()
    seal = tmp_path/f'{dataset}-{digest}.sealed-pack'
    scratch.rename(seal)
    waiver = 'e'*64
    journal = tmp_path/'journal'/(digest+'.json')
    monkeypatch.setattr(local_migration_window,'restore_waiver',lambda:waiver)
    monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:[])
    def attempt(apply):
        return blocks.retire_equivalent_seal(seal,frozen,journal,apply=apply,restore_waiver=waiver,
                                             guard=lambda:None,cold=cold)
    assert attempt(False)['state']=='planned'
    if damaged:
        with pytest.raises(SnapshotError,match='differs from the fixed D member'):
            attempt(True)
        assert seal.exists() and not journal.exists()
    else:
        result = attempt(True)
        assert result['state']=='retired' and result['reclaimed_allocated_bytes'] > 0
        assert not seal.exists() and journal.is_file()
    rebuilt = packed.fetch_packed_snapshot(cold,tmp_path/'restored',fixed)
    assert (rebuilt/blocks.DATABASE).read_bytes()==database.read_bytes()


@pytest.mark.parametrize("busy", [False, True])
def test_retire_loose_preparation_keeps_exact_D_recovery(tmp_path, monkeypatch, busy):
    from stockagent.data_sync import materialized_cache, packed_retention

    registry = tmp_path / "dataset-versions"
    stage = _stage(registry, 12)
    database = stage / blocks.DATABASE
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE source (id INTEGER PRIMARY KEY)")
        db.execute("INSERT INTO source VALUES (2317)")
    proof = {**_seal(stage), "source_relative":"private/tasks.sqlite"}
    intent = {"contract":"owned_sqlite_backup_intent_v1", "source_relative":proof["source_relative"],
              "target":blocks.DATABASE}
    atomic_write_json(stage / "snapshot.json", proof)
    atomic_write_json(stage / "backup-intent.json", intent)
    cold = tmp_path / "D"
    packed.initialize_packed_layout(cold, node_id="test")
    dataset = "original-state"
    fixed = packed.publish_packed_snapshot(cold, dataset, stage, node_id="test",
        metadata={"role":"private_consistent_sqlite_state", "source_relative":proof["source_relative"],
                  "shared_export":"false", "nas_export":"false"})
    pin_root = tmp_path / "retention"
    atomic_write_json(pin_root / packed_retention.RESEARCH_PIN_MARKER,
        {"contract":packed_retention.RESEARCH_PIN_CONTRACT, "schema_version":1})
    monkeypatch.setattr(blocks, 'D_HISTORY', cold)
    monkeypatch.setattr(blocks, 'RETENTION', pin_root)
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda *_a, **_kw: ['reader'] if busy else [])
    frozen = {"dataset":dataset, "snapshot_id":fixed.manifest["snapshot_id"], "manifest_sha256":fixed.manifest_sha256,
              "source_relative":proof["source_relative"], "consistent_state":proof}
    assert blocks.retire_loose_cold_copy(stage, frozen, apply=False, test_registry=registry)["state"] == "planned"
    assert database.is_file() and not blocks.pointer(stage).exists()
    if busy:
        with pytest.raises(BlockingIOError, match="still has a reader"):
            blocks.retire_loose_cold_copy(stage, frozen, apply=True, test_registry=registry)
        assert database.is_file() and not blocks.pointer(stage).exists()
        return
    result = blocks.retire_loose_cold_copy(stage, frozen, apply=True, test_registry=registry)
    assert result["D_readback"] and result["reclaimed_allocated_bytes"] > 0 and not database.exists()
    destination = tmp_path / "E-readback"
    destination.mkdir(mode=0o700)
    recovered = blocks.restore(stage, proof, destination, test_registry=registry)
    raw = (recovered / blocks.DATABASE).read_bytes()
    assert len(raw) == proof["snapshot_bytes"] and hashlib.sha256(raw).hexdigest() == proof["snapshot_sha256"]
    assert (recovered / "backup-intent.json").read_bytes() == (stage / "backup-intent.json").read_bytes()


def test_private_publisher_can_return_one_finished_database_before_parent_is_complete(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from stockagent.data_sync import dataset_migration as migration, packed_object_placement, packed_retention

    workspace = tmp_path / 'E'
    stage = _stage(workspace / blocks.REGISTRY, 7)
    with closing(sqlite3.connect(stage / blocks.DATABASE)) as db, db:
        db.execute('CREATE TABLE source (price INTEGER)')
        db.execute('INSERT INTO source VALUES (42)')
    logical = 'quotes/market.sqlite'
    proof = {**_seal(stage), 'source_relative': logical}
    atomic_write_json(stage / 'snapshot.json', proof)
    atomic_write_json(stage / 'backup-intent.json', {'contract': 'owned_sqlite_backup_intent_v1',
                      'source_relative': logical, 'target': blocks.DATABASE})
    name = 'market-state-' + hashlib.sha256(logical.encode()).hexdigest()[:12]
    cold = tmp_path / 'D'
    packed.initialize_packed_layout(cold, node_id='test')
    fixed = packed.publish_packed_snapshot(cold, name, stage, node_id='test',
        metadata={'role': 'private_consistent_sqlite_state', 'source_relative': logical,
                  'shared_export':'false', 'nas_export':'false'})
    row = {'dataset':name, 'consistent_state':proof, 'source_relative':logical, 'native_backup_state':'snapshot_ready',
           'snapshot_id':fixed.manifest['snapshot_id'], 'manifest_sha256':fixed.manifest_sha256,
           'retained_snapshot_staging':str(stage)}
    retention = tmp_path / 'retention'
    atomic_write_json(retention / packed_retention.RESEARCH_PIN_MARKER,
        {'contract':packed_retention.RESEARCH_PIN_CONTRACT, 'schema_version':1})
    monkeypatch.setattr(blocks, 'D_HISTORY', cold)
    monkeypatch.setattr(blocks, 'RETENTION', retention)
    monkeypatch.setattr(blocks.workspace_volume, 'check', lambda: {'mount_point':str(workspace)})
    operations = tmp_path / 'operations'
    monkeypatch.setattr(migration, 'MIGRATION_OPERATIONS', operations)
    monkeypatch.setattr(migration, '_migration_scratch_root', lambda *_a, **_kw: stage.parent.parent)
    monkeypatch.setattr(migration, '_sqlite_archive_layout_confirmed', lambda *_: True)
    target = {'available_bytes': 1, 'requested_at_epoch': 1}
    monkeypatch.setattr(packed_object_placement, 'load_policy', lambda: {
        'workspace_root':str(workspace), 'workspace_headroom':target, 'reserve_bytes':0})
    args = SimpleNamespace(migration_restore_waiver='a'*64, migration_state=operations / stage.parent.parent.name)
    entry = {'dataset':'market'}
    payload = stage / blocks.DATABASE
    migration._retire_sqlite_member_under_pressure(entry, args, cold, row)
    assert payload.is_file()
    target['available_bytes'] = 2**60
    migration._retire_sqlite_member_under_pressure(entry, args, cold, {**row, 'native_backup_state':'pending'})
    assert payload.is_file()
    migration._retire_sqlite_member_under_pressure(entry, args, cold, row)
    assert not payload.exists() and blocks.resolve(stage, proof)[1].manifest_sha256 == fixed.manifest_sha256
    migration._retire_sqlite_member_under_pressure(entry, args, cold, row)
    assert not payload.exists()


@pytest.mark.parametrize("already_published", [False,True])
def test_unpublished_closed_preparation_preserves_native_bytes_and_canonical_head(tmp_path,monkeypatch,already_published):
    from stockagent.data_sync import materialized_cache, packed_retention
    registry=tmp_path/"versions"
    stage=_stage(registry,1)
    with closing(sqlite3.connect(stage/blocks.DATABASE)) as db, db:
        db.execute("create table observation (value text)")
        db.execute("insert into observation values ('historical')")
    relative="original/store.sqlite"
    proof={**_seal(stage),"source_relative":relative}
    atomic_write_json(stage/"snapshot.json",proof)
    atomic_write_json(stage/"backup-intent.json",{"contract":"owned_sqlite_backup_intent_v1","target":blocks.DATABASE,"source_relative":relative})
    original="original-state-"+hashlib.sha256(relative.encode()).hexdigest()[:12]
    captured={"dataset":original,"source_relative":relative,"native_backup_state":"snapshot_ready","consistent_state":proof}
    cold=tmp_path/"cold"; pins=tmp_path/"pins"
    packed.initialize_packed_layout(cold,node_id="test")
    atomic_write_json(cold/"private-history.json",{k:False for k in ("shared_export","nas_export","source_retirement")})
    atomic_write_json(pins/packed_retention.RESEARCH_PIN_MARKER,{"contract":packed_retention.RESEARCH_PIN_CONTRACT,"schema_version":1})
    monkeypatch.setattr(blocks,"D_HISTORY",cold)
    monkeypatch.setattr(blocks,"RETENTION",pins)
    monkeypatch.setattr(materialized_cache,"process_references_many",lambda *a,**k:[])
    if already_published:
        existing=packed.publish_packed_snapshot(cold,original,stage,node_id="test",metadata={
            "role":"private_consistent_sqlite_state","source_relative":relative,"shared_export":"false","nas_export":"false"})
    opts=dict(restore_waiver="e"*64,test_registry=registry,preserve_unpublished=True)
    assert blocks.retire_loose_cold_copy(stage,captured,apply=False,**opts)["state"]=="recovery_planned"
    assert (stage/blocks.DATABASE).exists()
    result=blocks.retire_loose_cold_copy(stage,captured,apply=True,**opts)
    assert result["state"]=="retired" and result["previously_unpublished"]
    assert "missing_original_manifest_sha256" not in result and not (stage/blocks.DATABASE).exists()
    if already_published:
        assert result["manifest_sha256"]==existing.manifest_sha256
    else:
        assert not (cold/"heads"/original).exists()
    target=tmp_path/"check";target.mkdir(mode=0o700)
    restored=blocks.restore(stage,proof,target,test_registry=registry)
    assert hashlib.sha256((restored/blocks.DATABASE).read_bytes()).hexdigest()==proof["snapshot_sha256"]


def test_missing_old_SQLite_manifests_recover_with_one_base_and_a_delta(tmp_path, monkeypatch):
    from stockagent.data_sync import materialized_cache, packed_retention, packed_sqlite_delta

    registry = tmp_path / "dataset-versions"
    stages = [_stage(registry, n) for n in (1, 2)]
    with closing(sqlite3.connect(stages[0] / blocks.DATABASE)) as db, db:
        db.execute("CREATE TABLE source (id INTEGER PRIMARY KEY, value BLOB)")
        gen = random.Random(84)
        db.executemany("INSERT INTO source VALUES (?, ?)",
            ((i, gen.randbytes(128 * 1024)) for i in range(140)))
    shutil.copy2(stages[0] / blocks.DATABASE, stages[1] / blocks.DATABASE)
    with closing(sqlite3.connect(stages[1] / blocks.DATABASE)) as db, db:
        db.execute("UPDATE source SET value=? WHERE id=9", (b"x" * (128 * 1024),))

    cold = tmp_path / "D/.local-state/private-history"
    packed.initialize_packed_layout(cold, node_id="test")
    atomic_write_json(cold / "private-history.json", {k:False for k in
        ("shared_export", "nas_export", "source_retirement")})
    pin_root = tmp_path / "retention"
    atomic_write_json(pin_root / packed_retention.RESEARCH_PIN_MARKER,
        {"contract":packed_retention.RESEARCH_PIN_CONTRACT, "schema_version":1})
    monkeypatch.setattr(blocks, "D_HISTORY", cold)
    monkeypatch.setattr(blocks, "RETENTION", pin_root)
    monkeypatch.setattr(materialized_cache, "process_references_many", lambda *_a, **_kw: [])

    relative = "data/state.sqlite3"
    dataset = "test-state-" + hashlib.sha256(relative.encode()).hexdigest()[:12]
    proofs = []
    for i, stage in enumerate(stages):
        proof = {**_seal(stage), "source_relative":relative}
        atomic_write_json(stage / "snapshot.json", proof)
        atomic_write_json(stage / "backup-intent.json", {"contract":"owned_sqlite_backup_intent_v1",
            "source_relative":relative, "target":blocks.DATABASE})
        frozen = {"consistent_state":proof, "dataset":dataset, "source_relative":relative,
                  "snapshot_id":f"missing-{i}", "manifest_sha256":str(i)*64}
        with pytest.raises(FileNotFoundError):
            blocks.retire_loose_cold_copy(stage, frozen, apply=True, recover_missing=True, test_registry=registry)
        waiver = "a"*64
        assert blocks.retire_loose_cold_copy(stage, frozen, apply=False, recover_missing=True,
            restore_waiver=waiver, test_registry=registry)["state"] == "recovery_planned"
        result = blocks.retire_loose_cold_copy(stage, frozen, apply=True, recover_missing=True,
            restore_waiver=waiver, test_registry=registry)
        assert result["state"] == "retired" and result["D_readback"] is False
        assert result["missing_original_manifest_sha256"] == frozen["manifest_sha256"]
        assert not (stage / blocks.DATABASE).exists()
        proofs.append(proof)
    for i, (stage, proof) in enumerate(zip(stages, proofs)):
        _, fixed = blocks.resolve(stage, proof, test_registry=registry)
        assert fixed.manifest["metadata"]["missing_original_snapshot_id"] == f"missing-{i}"
        if i:
            assert fixed.manifest["schema_version"] == packed_sqlite_delta.SCHEMA
            assert fixed.manifest["archive"]["new_stored_bytes"] < proof["snapshot_bytes"] // 5
        dest = tmp_path / f"check-{i}"
        dest.mkdir(mode=0o700)
        restored = blocks.restore(stage, proof, dest, test_registry=registry)
        assert hashlib.sha256((restored / blocks.DATABASE).read_bytes()).hexdigest() == proof["snapshot_sha256"]


@pytest.mark.parametrize("state,layout_ready,busy,eligible", [
    ("prepared", True, False, True),
    ("prepared", True, True, False),
    ("prepared", False, False, False),
    ("preparing", True, False, False),
])
def test_pressure_retires_current_finmind_stage_only_after_final_D_layout(
    tmp_path, monkeypatch, state, layout_ready, busy, eligible
):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from stockagent.data_sync import dataset_migration as migration, packed_object_placement, workspace_volume

    operations = tmp_path / "owner" / "operations"
    workspace = tmp_path / "E"
    parent = tmp_path / "D"
    catalog = [{"dataset": "finmind-free", "publish": False}]
    plan = {"catalog": catalog, "policy": {}}
    plan_sha = migration._identity(plan)
    operation_name = plan_sha[:16] + "-" + "1" * 32
    operation = operations / operation_name
    registry = workspace / blocks.REGISTRY
    stage = registry / operation_name / "sqlite-snapshots" / ("sqlite-" + "2" * 32)
    stage.mkdir(parents=True)
    (stage / blocks.DATABASE).write_bytes(b"sealed")
    atomic_write_json(operations.parent / "current.json", {
        "operation_directory": str(operation), "plan_sha256": plan_sha,
    })
    atomic_write_json(operation / "plan.json", {
        **plan, "contract": migration.CONTRACT, "plan_sha256": plan_sha,
    })
    row = {"dataset": "finmind-free-state-fixed", "native_backup_state": "snapshot_ready",
           "retained_snapshot_staging": str(stage), "snapshot_id": "fixed", "manifest_sha256": "a" * 64}
    atomic_write_json(operation / "preparations/finmind-free.json", {
        "contract": migration.CONTRACT, "dataset": "finmind-free", "state": state, "sqlite_states": [row],
    })
    cfg = {"cold_root": str(parent), "mount_point": str(workspace), "minimum_free_bytes": 2**62}
    monkeypatch.setattr(migration, "MIGRATION_OPERATIONS", operations)
    monkeypatch.setattr(blocks, "D_HISTORY", parent / migration.PRIVATE_RELATIVE)
    monkeypatch.setattr(workspace_volume, "configuration", lambda: cfg)
    monkeypatch.setattr(workspace_volume, "check", lambda **_: cfg)
    monkeypatch.setattr(packed_object_placement, "load_policy", lambda: None)
    monkeypatch.setattr(migration, "resolve_packed_snapshot_id", lambda *_:
                        SimpleNamespace(manifest_sha256=row["manifest_sha256"], manifest={}))
    monkeypatch.setattr(migration, "_sqlite_archive_layout_confirmed", lambda *_: layout_ready)

    checked = []
    def retire(path, bound, *, apply, progress, restore_waiver):
        checked.append((path, bound, apply))
        return {"state": "planned"}

    monkeypatch.setattr(blocks, "retire_loose_cold_copy", retire)
    with migration._operation_owner(operation) if busy else nullcontext():
        result = migration.retire_historical_frozen_preparation(apply=False)
    assert result["state"] == ("planned" if eligible else "deferred" if busy else "no_recoverable_duplicate")
    assert checked == ([(stage, row, False)] if eligible else [])


def test_distinct_versions_share_chunks_and_restore_without_original_files(tmp_path):
    registry = tmp_path / "dataset-versions"
    first, second = _stage(registry, 1), _stage(registry, 2)
    with closing(sqlite3.connect(first / blocks.DATABASE)) as db, db:
        db.execute("CREATE TABLE source (id INTEGER PRIMARY KEY, value BLOB)")
        gen = random.Random(24)
        db.executemany("INSERT INTO source (value) VALUES (?)",
                       ((gen.randbytes(32 * 1024),) for _ in range(116)))
    shutil.copy2(first / blocks.DATABASE, second / blocks.DATABASE)
    with closing(sqlite3.connect(second / blocks.DATABASE)) as db, db:
        db.execute("UPDATE source SET value=? WHERE id=1", (b"v" * (32 * 1024),))
    prepared = []
    for stage in (first, second):
        proof = _seal(stage)
        root, release = blocks.publish(stage, proof, test_registry=registry)
        db = packed._load_inventory(root, release.manifest)[0]
        chunks = set(packed._storage_extents(db["storage"], db["size"]))
        assert chunks
        _bind(stage, proof, release)
        prepared.append((stage, proof, release, chunks))
    assert prepared[0][1]["snapshot_sha256"] != prepared[1][1]["snapshot_sha256"]
    assert prepared[0][3] & prepared[1][3]
    assert prepared[0][3] != prepared[1][3]
    for index, (stage, proof, _, _) in enumerate(prepared):
        (stage / blocks.DATABASE).unlink()
        empty = tmp_path / f"readback-{index}"
        empty.mkdir(mode=0o700)
        recovered = blocks.restore(stage, proof, empty, test_registry=registry)
        image = recovered / blocks.DATABASE
        assert hashlib.sha256(image.read_bytes()).hexdigest() == proof["snapshot_sha256"]
        assert (recovered / "backup-intent.json").read_bytes() == (stage / "backup-intent.json").read_bytes()
        with closing(sqlite3.connect(image.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
            assert db.execute("SELECT count(*) FROM source").fetchone() == (116,)


def test_refuses_unsealed_stage_and_wrong_version_pointer(tmp_path):
    registry = tmp_path / "dataset-versions"
    stage = _stage(registry, 7)
    with closing(sqlite3.connect(stage / blocks.DATABASE)) as db, db:
        db.execute("CREATE TABLE source (id INTEGER PRIMARY KEY)")
    proof = _seal(stage)
    (stage / (blocks.DATABASE + "-wal")).touch()
    with pytest.raises(SnapshotError, match="open"):
        blocks.publish(stage, proof, test_registry=registry)
    (stage / (blocks.DATABASE + "-wal")).unlink()
    _, release = blocks.publish(stage, proof, test_registry=registry)
    _bind(stage, proof, release)
    with pytest.raises(SnapshotError, match="binding"):
        blocks.resolve(stage, {**proof, "snapshot_sha256": "f" * 64}, test_registry=registry)


def test_damaged_workspace_object_does_not_fall_back_to_the_unretired_input(tmp_path):
    registry = tmp_path / "dataset-versions"
    stage = _stage(registry, 8)
    with closing(sqlite3.connect(stage / blocks.DATABASE)) as db, db:
        db.execute("CREATE TABLE source (id INTEGER PRIMARY KEY, value BLOB)")
        db.execute("INSERT INTO source (value) VALUES (?)", (random.Random(31).randbytes(2 * blocks.BLOCK_BYTES),))
    proof = _seal(stage)
    root, release = blocks.publish(stage, proof, test_registry=registry)
    _bind(stage, proof, release)
    obj = root / release.manifest["archive"]["objects"][0]["relpath"]
    with obj.open("r+b") as stream:
        original = stream.read(1)
        stream.seek(0)
        stream.write(bytes([original[0] ^ 1]))
    scratch = tmp_path / "restore"
    scratch.mkdir(mode=0o700)
    with pytest.raises(SnapshotError, match="checksum"):
        blocks.restore(stage, proof, scratch, test_registry=registry)
    assert hashlib.sha256((stage / blocks.DATABASE).read_bytes()).hexdigest() == proof["snapshot_sha256"]
