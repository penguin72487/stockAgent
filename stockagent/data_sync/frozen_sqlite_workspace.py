"""Use the packed store to share blocks of closed E migration snapshots.

Only the retained preparation copy is represented here. Its native backup
receipts, original D version bindings and current writer remain unchanged.
Restore uses a fresh private directory, never the source SQLite or a WAL.
"""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import tempfile
import zipfile

from stockagent.data_sync import packed_snapshots as packed, workspace_volume
from stockagent.data_sync.desync_snapshots import SnapshotError, _fsync_directory, atomic_write_json

CONTRACT = "stockagent.frozen_sqlite_workspace_blocks.v1"
BLOCK_BYTES = 1024**2
DATABASE = "snapshot.sqlite3"
CONTROLS = ("snapshot.json", "backup-intent.json")
REGISTRY = "migration/dataset-versions"
STORE = ".frozen-sqlite-blocks-v1"
D_HISTORY = Path("/srv/stockagent-packed/.local-state/private-history")
RETENTION = Path("/var/lib/stockagent-packed-retention")
_OPERATION = re.compile(r"[0-9a-f]{16}-[0-9a-f]{32}")
_STAGE = re.compile(r"sqlite-[0-9a-f]{32}")
_SHA = re.compile(r"[0-9a-f]{64}")


def pointer(stage: Path) -> Path:
    return stage.with_suffix(".workspace-blocks.json")


def _read_control(path: Path) -> dict:
    if path.resolve() != path:
        raise SnapshotError("frozen SQLite control is redirected")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        if (not stat.S_ISREG(before.st_mode) or before.st_size > 64 * 1024
                or before.st_nlink != 1):
            raise SnapshotError("frozen SQLite control is not a bounded owned file")
        raw = stream.read(before.st_size + 1)
        if len(raw) != before.st_size or packed._source_stat(path.lstat()) != packed._source_stat(before):
            raise SnapshotError("frozen SQLite control changed while reading")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise SnapshotError("frozen SQLite control is not an object")
    return value


def _registry(stage: Path, test_registry: Path | None = None) -> Path:
    if (stage.resolve() != stage or not stage.is_dir() or not _STAGE.fullmatch(stage.name)
            or stage.parent.name != "sqlite-snapshots" or not _OPERATION.fullmatch(stage.parent.parent.name)):
        raise SnapshotError("not an owned frozen SQLite stage")
    if test_registry is None:
        observed = workspace_volume.check()
        registry = Path(observed["mount_point"]) / REGISTRY
    else:
        registry = test_registry
    if (stage.parents[2] != registry or registry.resolve() != registry
            or registry.stat().st_dev != stage.stat().st_dev):
        raise SnapshotError("frozen SQLite stage is outside its enrolled filesystem")
    return registry


def _identity(proof: dict) -> tuple[str, int]:
    digest, size = proof.get("snapshot_sha256"), proof.get("snapshot_bytes")
    if (proof.get("contract") != "sqlite_backup_api_consistent_state_v1"
            or proof.get("destination_connections_closed") is not True
            or proof.get("raw_main_wal_shm_byte_copy") is not False
            or not isinstance(digest, str) or not _SHA.fullmatch(digest)
            or type(size) is not int or size <= 0):
        raise SnapshotError("not a sealed native SQLite backup")
    return digest, size


def _store(registry: Path, *, create=False) -> Path:
    store = registry / STORE
    if create:
        store.mkdir(mode=0o700, exist_ok=True)
    info = store.lstat()
    if (store.resolve() != store or not stat.S_ISDIR(info.st_mode)
            or stat.S_IMODE(info.st_mode) != 0o700 or info.st_uid != os.geteuid()
            or info.st_dev != registry.stat().st_dev):
        raise SnapshotError("frozen SQLite block store is not private and local")
    return store


def _database_entry(root, release, proof):
    digest, size = _identity(proof)
    rows = packed._load_inventory(root, release.manifest)
    metadata = release.manifest.get("metadata", {})
    if (metadata != {"role": CONTRACT, "shared_export": "false", "nas_export": "false"}
            or len(rows) != 1 or rows[0].get("path") != DATABASE
            or rows[0].get("kind") != "file" or rows[0].get("size") != size
            or rows[0].get("sha256") != digest
            or (size > BLOCK_BYTES and rows[0]["storage"].get("kind") != "chunks")):
        raise SnapshotError("frozen SQLite archive differs from its native backup")
    return rows[0]


def publish(stage: Path, proof: dict, *, test_registry=None, progress=None):
    """Seal one SQLite file; unchanged 1 MiB blocks use the same CAS objects."""
    registry = _registry(stage, test_registry)
    digest, size = _identity(proof)
    database = stage / DATABASE
    info = database.lstat()
    if (set(p.name for p in stage.iterdir()) != {DATABASE, *CONTROLS}
            or _read_control(stage / "snapshot.json") != proof
            or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != size):
        raise SnapshotError("SQLite stage is open, redirected or changed")
    if test_registry is None:
        workspace_volume.admit(size + 8 * BLOCK_BYTES)
    root = _store(registry, create=True)
    packed.initialize_packed_layout(root)
    # All the inputs are private on this same restricted workspace. The
    # original source/operation and D manifest remain in each separate binding.
    dataset = "frozen-sqlite-" + digest[:40]
    release = packed.publish_packed_snapshot(
        root, dataset, stage, included_root_files=(DATABASE,),
        large_file_layout=packed.CHUNKED_LARGE_FILE_LAYOUT, file_chunk_bytes=BLOCK_BYTES,
        loose_file_threshold_bytes=BLOCK_BYTES,
        batch_directory_fsync=True, compression_level=1,
        metadata={"role": CONTRACT, "shared_export": "false", "nas_export": "false"},
        progress=progress,
    )
    if _database_entry(root, release, proof)["mode"] != stat.S_IMODE(info.st_mode):
        raise SnapshotError("frozen SQLite mode differs")
    return root, release


def binding(stage, proof, release, *, original_dataset, original_snapshot, original_manifest_sha256):
    digest, size = _identity(proof)
    if not _SHA.fullmatch(original_manifest_sha256):
        raise SnapshotError("frozen SQLite has no fixed D version identity")
    return {"contract": CONTRACT, "stage": str(stage), "snapshot_sha256": digest, "bytes": size,
            "dataset": release.manifest["dataset"], "snapshot_id": release.manifest["snapshot_id"],
            "manifest_sha256": release.manifest_sha256, "original_D_dataset": original_dataset,
            "original_D_snapshot_id": original_snapshot, "original_D_manifest_sha256": original_manifest_sha256}


def _cold_pin(manifest_sha256):
    from stockagent.data_sync.packed_retention import RESEARCH_PIN_CONTRACT, RESEARCH_PIN_MARKER

    if not isinstance(manifest_sha256, str) or not _SHA.fullmatch(manifest_sha256):
        raise SnapshotError("frozen SQLite D reference SHA differs")
    marker = RETENTION / RESEARCH_PIN_MARKER
    if _read_control(marker) != {"contract": RESEARCH_PIN_CONTRACT, "schema_version": 1}:
        raise SnapshotError("frozen SQLite original pin registry is unavailable")
    return RETENTION / "research-pins" / ("frozen-reader-" + manifest_sha256) / "source.pin.json"


def _require_cold_database(root, release, proof):
    digest, size = _identity(proof)
    metadata = release.manifest.get("metadata", {})
    if (metadata.get("role") != "private_consistent_sqlite_state"
            or metadata.get("source_relative") != proof.get("source_relative")
            or metadata.get("shared_export") != "false" or metadata.get("nas_export") != "false"):
        raise SnapshotError("frozen SQLite D observation belongs to another source")
    archive = release.manifest["archive"]
    for item in (archive["inventory"], *archive["objects"]):
        name = item["relpath"]
        if packed._read_object_path(root, name, "frozen SQLite D object") != root / name:
            raise SnapshotError("frozen SQLite cold copy still has an E placement")
    rows = packed._load_inventory(root, release.manifest)
    by_name = {row["path"]: row for row in rows}
    row = by_name.get(DATABASE, {})
    if (set(by_name) - {DATABASE, *CONTROLS} or any(item["kind"] != "file" for item in rows)
            or row.get("sha256") != digest or row.get("size") != size):
        raise SnapshotError("D observation differs from its sealed SQLite bytes")
    return row


def retire_equivalent_seal(seal, frozen, journal, *, apply, restore_waiver, guard, progress=None, cold=None):
    """Release an abandoned E encoding of the already committed native backup."""
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
    from stockagent.data_sync.local_migration_window import restore_waiver as active_waiver
    from stockagent.data_sync.materialized_cache import process_references_many
    from stockagent.data_sync.cold_tiers import ColdTierOwnerBusy

    cold = D_HISTORY if cold is None else cold
    dataset = packed.validate_slug(frozen['dataset'], 'frozen SQLite seal dataset')
    filename = re.fullmatch(re.escape(dataset) + r'-([a-f0-9]{64})\.sealed-pack', seal.name)
    proof = frozen['consistent_state']
    if (filename is None or seal.resolve() != seal or not _SHA.fullmatch(str(restore_waiver))
            or type(apply) is not bool or journal.resolve() != journal):
        raise SnapshotError('equivalent SQLite seal is outside its enrolled scope')
    encoded = filename[1]
    if journal.name != encoded+'.json':
        raise SnapshotError('equivalent SQLite seal retirement journal differs')
    def fixed_members():
        release = packed.resolve_packed_snapshot_id(cold,dataset,frozen['snapshot_id'])
        if release.manifest_sha256 != frozen['manifest_sha256']:
            raise SnapshotError('equivalent SQLite seal lost its fixed D manifest')
        _require_cold_database(cold,release,proof)
        return {row['path']:row for row in packed._iter_inventory(cold,release.manifest)}

    before = payload_info(seal)
    if before['uid'] != os.geteuid() or before['nlink'] != 1 or before['xattrs'] or before['mode'] & 0o022:
        raise SnapshotError('SQLite seal is shared or changed')
    expected = fixed_members()
    identity = {'contract':CONTRACT+'.equivalent_seal', 'dataset':dataset, 'stage':str(seal),
                'encoded_sha256':encoded, 'snapshot_sha256':proof['snapshot_sha256'],
                'manifest_sha256':frozen['manifest_sha256'], 'source_signature':before,
                'allocated_bytes':before['allocated'], 'D_readback':False,
                'migration_restore_waiver':restore_waiver}
    def inspect(members):
        with zipfile.ZipFile(seal) as archive:
            items = archive.infolist()
            names = {item.filename for item in items}
            if (len(items) != len(names) or not {DATABASE,'snapshot.json'} <= names
                    or not names <= members.keys() or any(
                        item.is_dir() or item.file_size != members[item.filename]['size'] for item in items)):
                raise SnapshotError('equivalent SQLite seal has a different member inventory')
            total = sum(item.file_size for item in items)
            completed = 0
            for item in items:
                digest = hashlib.sha256()
                with archive.open(item) as member:
                    while block := member.read(8*1024**2):
                        digest.update(block)
                        completed += len(block)
                        if progress is not None:
                            progress({'stage':'verifying_frozen_preparation','dataset':dataset,
                                      'completed_bytes':completed,'total_bytes':total})
                if digest.hexdigest() != members[item.filename]['sha256']:
                    raise SnapshotError('equivalent SQLite seal differs from the fixed D member')
    if not apply:
        return {**identity,'state':'planned','reclaimed_allocated_bytes':0}

    def unreferenced():
        return not process_references_many((seal,), inode_keys={(before['device'],before['inode'])},
                                            include_current_process=True)
    if not unreferenced():
        raise BlockingIOError('equivalent SQLite seal is still in use')
    prior = _read_control(journal) if journal.exists() else {}
    if prior != {**identity,'state':'verified'}:
        if stable_payload_hash(seal,before) != encoded:
            raise SnapshotError('equivalent SQLite seal encoded SHA differs')
        inspect(expected)
        if payload_info(seal) != before:
            raise SnapshotError('equivalent SQLite seal changed while verifying')
        atomic_write_json(journal,{**identity,'state':'verified'},durable=True)
    # Queue only the existing global owner, while holding no dataset locks.
    # Once granted, check the small fixed generation, then retire the E name.
    locks = cold/'.local-state/locks'
    with ExitStack() as stack:
        try:
            stack.enter_context(packed._try_publication_lock(locks/'publish-retention-global.lock',shared=True))
        except packed.PackedPublicationBusy as error:
            def waiting():
                guard()
                if progress is not None:
                    progress({'stage':'waiting_D_publication_turn','dataset':dataset})
            waiting()
            owner = ColdTierOwnerBusy('private_publisher',error.lock_path,error.lock_identity)
            if not stack.enter_context(owner.acquire_after_wait(60,shared=True,heartbeat=waiting)):
                raise
        stack.enter_context(packed._try_publication_lock(locks/f'publish-{dataset}.lock',shared=True))
        guard()
        if (active_waiver() != restore_waiver or fixed_members() != expected
                or payload_info(seal) != before or not unreferenced()):
            raise SnapshotError('equivalent SQLite seal or D closure changed before retirement')
        seal.unlink()
        _fsync_directory(seal.parent)
    result = {**identity,'state':'retired','reclaimed_allocated_bytes':before['allocated']}
    atomic_write_json(journal,result,durable=True)
    return result


def _recovery_metadata(frozen):
    original = packed.validate_slug(frozen["dataset"], "original SQLite dataset")
    snapshot = packed.validate_slug(frozen["snapshot_id"], "original SQLite snapshot")
    digest = packed._validate_hash(frozen["manifest_sha256"], "original SQLite manifest")
    dataset = "retained-sqlite-" + original
    metadata = {"role": "private_consistent_sqlite_state", "source_relative": frozen["source_relative"],
                "shared_export": "false", "nas_export": "false", "original_sqlite_dataset": original,
                "missing_original_snapshot_id": snapshot, "missing_original_manifest_sha256": digest}
    return dataset, metadata


def _unpublished_metadata(original, proof):
    original = packed.validate_slug(original, "sealed preparation dataset")
    digest, _ = _identity(proof)
    scope = hashlib.sha256(original.encode()).hexdigest()[:12]
    dataset = f"prepared-sqlite-{original[:45]}-{scope}-{digest[:24]}"
    return dataset, {"role":"private_consistent_sqlite_state", "source_relative":proof["source_relative"],
                     "shared_export":"false", "nas_export":"false", "original_sqlite_dataset":original,
                     "sealed_unpublished_sha256":digest}


def require_recovery_publication(cold, dataset, stage, metadata, digest):
    """The RAM path is only for a sealed historical preparation in local custody."""
    from stockagent.data_sync.local_migration_window import restore_waiver

    packed._validate_hash(digest, "recovered native SQLite SHA")
    if (cold != D_HISTORY or not isinstance(metadata, dict)
            or metadata.get("role") != "private_consistent_sqlite_state"
            or metadata.get("shared_export") != "false" or metadata.get("nas_export") != "false"):
        raise SnapshotError("SQLite recovery publication is outside private history")
    original = packed.validate_slug(metadata.get("original_sqlite_dataset"), "original SQLite dataset")
    proof = _read_control(stage / "snapshot.json")
    if "sealed_unpublished_sha256" in metadata:
        if (dataset, metadata) != _unpublished_metadata(original, proof):
            raise SnapshotError("unpublished SQLite recovery binding differs")
    else:
        old = packed._validate_hash(metadata.get("missing_original_manifest_sha256"), "original SQLite manifest")
        packed.validate_slug(metadata.get("missing_original_snapshot_id"), "original SQLite snapshot")
        if dataset not in {"retained-sqlite-" + original, "retained-sqlite-" + old[:12] + "-" + original}:
            raise SnapshotError("SQLite recovery dataset differs from its original source")
    if (_identity(proof)[0] != digest or proof.get("source_relative") != metadata["source_relative"]
            or {path.name for path in stage.iterdir()} != {DATABASE, *CONTROLS}):
        raise SnapshotError("SQLite recovery source no longer matches the sealed preparation")
    if cold in packed._NATIVE_IMMUTABLE_ROOTS:
        _registry(stage)
        if restore_waiver() is None:
            raise SnapshotError("historical SQLite recovery needs the active migration waiver")


def _recover_historical_database(stage, frozen, proof, *, guard, progress, unpublished=False):
    from stockagent.data_sync import dataset_migration, packed_sqlite_delta as delta

    original = frozen["dataset"]
    # If a later revision is too different for the bounded delta, it starts
    # another base in the same original-source family. Older pins still resolve.
    if unpublished:
        dataset, metadata = _unpublished_metadata(original,proof)
        alternate = dataset
        # A previous source publication can already contain this exact native
        # observation, even if its old preparation never recorded the D ID.
        for path in sorted((D_HISTORY/"manifests"/original).glob("*.json")):
            fixed = packed.resolve_packed_snapshot_id(D_HISTORY,original,path.stem,require_objects=False)
            try:
                _require_cold_database(D_HISTORY,fixed,proof)
            except SnapshotError as error:
                if str(error) not in {"D observation differs from its sealed SQLite bytes",
                                      "frozen SQLite D observation belongs to another source",
                                      "frozen SQLite cold copy still has an E placement"}:
                    raise
            else:
                return fixed, False
    else:
        dataset, metadata = _recovery_metadata(frozen)
        alternate = "retained-sqlite-" + frozen["manifest_sha256"][:12] + "-" + original
    for name in dict.fromkeys((dataset, alternate)):
        for manifest in sorted((D_HISTORY / "manifests" / name).glob("*.json")):
            fixed = packed.resolve_packed_snapshot_id(D_HISTORY, name, manifest.stem, require_objects=False)
            if fixed.manifest.get("metadata") == metadata:
                # A previous attempt may have committed D before installing its reader pin.
                packed.verify_packed_snapshot(D_HISTORY, fixed, progress=progress)
                return fixed, False

    def delta_progress(phase, done, total):
        stage_name = ("verify-cold-objects" if phase in {"reading_base", "checking_sqlite_encoded_objects"}
                      else "packing-frozen-database")
        progress({"stage": stage_name, "completed_bytes": done, "total_bytes": total})

    real = D_HISTORY in packed._NATIVE_IMMUTABLE_ROOTS
    def wait_D(count):
        return dataset_migration._publication_write_admission(count, progress=progress, wait_seconds=600)

    admission = wait_D if real else None
    if not unpublished and (D_HISTORY / "heads" / dataset).is_dir():
        try:
            fixed = delta.publish(D_HISTORY, dataset, stage, node_id=None, metadata=metadata,
                                  consistent_state=proof, guard=guard, progress=delta_progress,
                                  retained_recovery=True, write_admission=admission)
        except delta.FrameScratchFull:
            fixed = None  # This pair did not fit as a small change set.
        if fixed is not None:
            # Delta's byte-identical no-op can use the earlier generation. Its
            # archived database still matches the same native SHA.
            if fixed.manifest.get("metadata") != metadata:
                packed.verify_packed_snapshot(D_HISTORY, fixed, progress=progress)
            return fixed, True
        if packed.resolve_latest_packed(D_HISTORY, dataset, require_objects=False).manifest["schema_version"] == delta.SCHEMA:
            dataset = alternate

    raw_bytes = proof["snapshot_bytes"]
    if real:
        # Preflight the worst case without holding the D admission lock while
        # compressing. Installation checks again for the actual encoded bytes.
        required = raw_bytes + raw_bytes // 100 + 16 * 1024**2
        available = shutil.disk_usage(D_HISTORY).free
        reserve = dataset_migration._source_cold_minimum(D_HISTORY.parents[1])
        if available < reserve + required:
            raise dataset_migration._PublicationObjectCapacity(required, available, reserve)

    def pack_progress(event):
        stage_name = event["stage"]
        if stage_name == "packing_changed_small_files":
            progress({"stage": "packing-frozen-database", "completed_bytes": event["logical_bytes_processed"],
                      "total_bytes": event["logical_bytes_total"]})
        elif stage_name == "installing_sealed_source_batch":
            progress({"stage": stage_name, "completed_bytes": event["completed_bytes"],
                      "total_bytes": event["batch_D_encoded_bytes"]})

    fixed = packed.publish_packed_snapshot(D_HISTORY, dataset, stage, metadata=metadata, source_guard=guard,
        publication_lock_nonblocking=True, pack_layout=packed.SOURCE_DATASET_PACK_LAYOUT, pack_target_bytes=0,
        loose_file_threshold_bytes=raw_bytes+1, large_file_layout=packed.WHOLE_LARGE_FILE_LAYOUT,
        compression_level=1, batch_directory_fsync=True, write_admission=admission,
        recovered_sqlite_sha256=proof["snapshot_sha256"], progress=pack_progress)
    return fixed, True


def retire_loose_cold_copy(stage, frozen, *, apply, restore_waiver=None, test_registry=None, progress=None,
                           recover_missing=False, preserve_unpublished=False, commit_turn=None):
    """Use the original EX owner or a scoped grant for a durable D child."""
    from concurrent.futures import ThreadPoolExecutor
    from stockagent.data_sync.immutable_cache_files import payload_info, stable_payload_hash
    from stockagent.data_sync.materialized_cache import process_references_many

    _registry(stage, test_registry)
    if commit_turn is not None and (recover_missing or preserve_unpublished):
        raise SnapshotError('uncommitted recovery requires the exclusive operation')
    if type(apply) is not bool:
        raise SnapshotError("frozen SQLite retirement requires an explicit apply mode")
    if restore_waiver is not None and not _SHA.fullmatch(restore_waiver):
        raise SnapshotError('frozen SQLite retirement waiver identity differs')
    proof = frozen["consistent_state"]
    digest, size = _identity(proof)
    database = stage / DATABASE
    stage_info = stage.stat()
    if (stage_info.st_uid != os.geteuid() or stage_info.st_mode & 0o022
            or set(path.name for path in stage.iterdir()) != {DATABASE, *CONTROLS}
            or _read_control(stage / "snapshot.json") != proof):
        raise SnapshotError("frozen SQLite preparation is not sealed")
    intent = _read_control(stage / "backup-intent.json")
    if (intent.get("contract") != "owned_sqlite_backup_intent_v1" or intent.get("target") != DATABASE
            or intent.get("source_relative") != frozen["source_relative"]
            or proof.get("source_relative") != frozen["source_relative"]):
        raise SnapshotError("frozen SQLite preparation intent differs")
    before = payload_info(database)
    if (before["size"] != size or before["uid"] != os.geteuid() or before["nlink"] != 1
            or before["mode"] & 0o022 or before["xattrs"]):
        raise SnapshotError("frozen SQLite duplicate is shared, open to writers or changed")
    if preserve_unpublished:
        if (not restore_waiver or recover_missing or frozen.get("native_backup_state")!="snapshot_ready"
                or "snapshot_id" in frozen or "manifest_sha256" in frozen):
            raise SnapshotError("only a closed, unpublished native preparation can be preserved")
        fixed, recover = None, True
    else:
        recover = False
        try:
            fixed = packed.resolve_packed_snapshot_id(D_HISTORY, frozen["dataset"], frozen["snapshot_id"])
            if fixed.manifest_sha256 != frozen["manifest_sha256"]:
                raise SnapshotError("frozen SQLite preparation's D identity differs")
        except FileNotFoundError:
            original = D_HISTORY / "manifests" / frozen["dataset"] / (frozen["snapshot_id"] + ".json")
            if not recover_missing or not restore_waiver or os.path.lexists(original):
                raise
            fixed, recover = None, True

    result = {"dataset": frozen["dataset"], "stage": str(stage), "snapshot_sha256": digest,
              "allocated_bytes": before["allocated"], "reclaimed_allocated_bytes": 0, "state": "planned"}
    refs = lambda: process_references_many((database,),
        inode_keys={(before["device"], before["inode"])}, include_current_process=True)

    def source_guard():
        if (payload_info(database) != before or _read_control(stage / "snapshot.json") != proof
                or _read_control(stage / "backup-intent.json") != intent):
            raise SnapshotError("frozen SQLite preparation changed")

    def report(event):
        if progress is not None:
            progress({**event, "dataset":frozen["dataset"], "allocated_bytes":before["allocated"]})

    if recover:
        if preserve_unpublished:
            _unpublished_metadata(frozen["dataset"],proof)
            result["previously_unpublished"] = True
        else:
            _recovery_metadata(frozen)
            result["missing_original_manifest_sha256"] = frozen["manifest_sha256"]
        if os.path.lexists(pointer(stage)):
            # Resume after the reader pointer was persisted but before unlink.
            previous, fixed = resolve(stage, proof, test_registry=test_registry)
            if previous != D_HISTORY:
                raise SnapshotError("SQLite recovery stage already has another storage binding")
        result.update(recovered_from_retained_preparation=True)
        if not apply:
            return {**result, "state": "recovery_planned"}
        if refs():
            raise BlockingIOError("frozen SQLite preparation still has a reader")
        if fixed is None:
            fixed, encoded_original = _recover_historical_database(
                stage, frozen, proof, guard=source_guard, progress=report,
                **({"unpublished":True} if preserve_unpublished else {}))
        else:
            packed.verify_packed_snapshot(D_HISTORY, fixed, progress=report)
            encoded_original = False
    else:
        encoded_original = False
    dataset, snapshot_id = fixed.manifest["dataset"], fixed.manifest["snapshot_id"]
    result["manifest_sha256"] = fixed.manifest_sha256
    saved = binding(stage, proof, fixed, original_dataset=dataset,
        original_snapshot=snapshot_id, original_manifest_sha256=fixed.manifest_sha256)
    saved["storage"] = "cold-D"
    pointer_path = pointer(stage)
    if os.path.lexists(pointer_path) and _read_control(pointer_path) != saved:
        raise SnapshotError("frozen SQLite already has a different recovery binding")
    if _require_cold_database(D_HISTORY, fixed, proof)["mode"] != before["mode"]:
        raise SnapshotError("frozen SQLite cold mode differs")
    if not apply:
        return result
    if not recover and refs():
        raise BlockingIOError("frozen SQLite preparation still has a reader")
    if encoded_original:
        actual = digest  # The canonical encoder checked the full native backup SHA as it wrote.
    elif restore_waiver:
        report({'stage': 'hash-E-preparation'})
        actual = stable_payload_hash(database, before)
    else:
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="frozen-E-SHA") as pool:
            local = pool.submit(stable_payload_hash, database, before)
            packed.verify_packed_snapshot(D_HISTORY, fixed, reconstruct_all=True, progress=report)
            actual = local.result()
    if actual != digest:
        raise SnapshotError("loose frozen SQLite duplicate SHA differs")
    report({"stage":"waiting_D_publication_turn"})
    # A concurrent installer may take the short lock while the reads run.
    # Keep this verified batch and wait for its commit turn without initiating
    # another D read or holding the global lock during verification.
    with ExitStack() as cut:
        with packed._try_publication_lock(
                D_HISTORY / ".local-state/locks/publish-retention-global.lock", shared=True, blocking=True):
            pin = _cold_pin(fixed.manifest_sha256)
            current = packed.resolve_packed_snapshot_id(D_HISTORY, dataset, snapshot_id)
            if current.manifest_sha256 != fixed.manifest_sha256:
                raise SnapshotError("frozen SQLite D identity changed during verification")
            _require_cold_database(D_HISTORY, current, proof)
            # All blocking lock acquisitions and the hash precede the short
            # operation cut. It spans both the pin and the final E unlink.
            fence = None
            if commit_turn is not None:
                _, fence = cut.enter_context(commit_turn())
                source_guard()
                if os.path.lexists(pointer_path) and _read_control(pointer_path) != saved:
                    raise SnapshotError('frozen SQLite reader changed during handoff')
                fence()
            pin.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            if pin.parent.resolve(strict=True) != pin.parent:
                raise SnapshotError("frozen SQLite pin scope is redirected")
            if not os.path.lexists(pin):
                packed.write_packed_pin(pin, current, exclusive=True)
            pinned = packed.resolve_packed_pin(D_HISTORY, pin, expected_dataset=dataset)
            if pinned.manifest_sha256 != fixed.manifest_sha256:
                raise SnapshotError("frozen SQLite D reader pin differs")
            if fence:
                fence()
            atomic_write_json(pointer_path, saved, durable=True)
        # The D binding is durable and recoverable before the E name can vanish.
        source_guard()
        if refs():
            raise SnapshotError("frozen SQLite preparation gained a reader")
        if fence:
            fence()
        database.unlink()
        _fsync_directory(stage)
    return {**result, "state": "retired", "D_readback": restore_waiver is None,
            **({'migration_restore_waiver': restore_waiver} if restore_waiver else {}),
            "reclaimed_allocated_bytes": before["allocated"]}


def resolve(stage: Path, proof: dict, *, test_registry=None):
    registry = _registry(stage, test_registry)
    saved = _read_control(pointer(stage))
    digest, size = _identity(proof)
    if (saved.get("contract") != CONTRACT or saved.get("stage") != str(stage)
            or saved.get("snapshot_sha256") != digest or saved.get("bytes") != size
            or _read_control(stage / "snapshot.json") != proof):
        raise SnapshotError("SQLite workspace version binding differs")
    if saved.get("storage") == "cold-D":
        fixed = packed.resolve_packed_pin(D_HISTORY, _cold_pin(saved.get("original_D_manifest_sha256")),
            expected_dataset=saved["original_D_dataset"])
        expected = binding(stage, proof, fixed, original_dataset=fixed.manifest["dataset"],
            original_snapshot=fixed.manifest["snapshot_id"], original_manifest_sha256=fixed.manifest_sha256)
        if saved != {**expected, "storage": "cold-D"}:
            raise SnapshotError("frozen SQLite D reader binding changed")
        _require_cold_database(D_HISTORY, fixed, proof)
        return D_HISTORY, fixed
    if "storage" in saved or saved.get("dataset") != "frozen-sqlite-" + digest[:40]:
        raise SnapshotError("SQLite workspace version binding differs")
    root = _store(registry)
    release = packed.resolve_packed_snapshot_id(root, saved["dataset"], saved["snapshot_id"])
    if release.manifest_sha256 != saved.get("manifest_sha256"):
        raise SnapshotError("SQLite workspace manifest changed")
    _database_entry(root, release, proof)
    return root, release


def restore(stage: Path, proof: dict, destination: Path, *, test_registry=None, progress=None) -> Path:
    """Reconstruct this exact version into a newly owned empty directory."""
    root, release = resolve(stage, proof, test_registry=test_registry)
    restored = packed.fetch_packed_snapshot(root, destination, release, verification_only=True, progress=progress)
    if set(p.name for p in stage.iterdir()) - {DATABASE, *CONTROLS}:
        raise SnapshotError("unexpected members in frozen SQLite source stage")
    for name in CONTROLS:
        _read_control(stage / name)
        shutil.copy2(stage / name, restored / name, follow_symlinks=False)
    return restored


@contextmanager
def materialized(stage: Path, proof: dict | None):
    """Original migration reader: keep old fast path, decode only archived snapshots."""
    if os.path.lexists(stage / DATABASE) or not os.path.lexists(pointer(stage)):
        yield stage
        return
    if proof is None:
        raise SnapshotError("archived SQLite is missing its native backup proof")
    _registry(stage)
    _, size = _identity(proof)
    workspace_volume.admit(size + 8 * BLOCK_BYTES)
    with tempfile.TemporaryDirectory(dir=stage.parent, prefix=".frozen-sqlite-restore-") as scratch:
        yield restore(stage, proof, Path(scratch))


def main():
    """Allow exact-file recovery without the original D disk or migration worker."""
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path, help="exact original sqlite-... staging directory")
    parser.add_argument("--output", type=Path, required=True, help="fresh empty private directory (0700)")
    args = parser.parse_args()
    stage = args.stage.absolute()
    print(restore(stage, _read_control(stage / "snapshot.json"), args.output.absolute()))


if __name__ == "__main__":
    main()
