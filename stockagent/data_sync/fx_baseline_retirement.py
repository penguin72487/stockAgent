"""Retire byte-recoverable legacy FX baselines through the Yahoo working owner."""
from __future__ import annotations

from contextlib import ExitStack
import csv
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import re

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_text, sha256_file
from stockagent.data.partitioned_parquet import ParquetSource, discover_sources, logical_name
from stockagent.data_sync import packed_member_stream as stream, packed_snapshots as packed
from stockagent.data_sync.artifact_consumers import artifact_service_references
from stockagent.data_sync.cold_primary import verify_cold_resilience
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.immutable_cache_files import payload_info
from stockagent.data_sync.materialized_cache import process_references_many
from stockagent.data_sync.remote_legacy_return import active_configuration_references_many
from stockagent.data_sync.workspace_source_handoff import guard_path

CONTRACT = "verified_fx_working_baseline_retirement_v1"
COLD = Path("/srv/stockagent-packed")
RETENTION = Path("/var/lib/stockagent-packed-retention")
DATASET = "yahoo-market"
BACKUP_POLICY = Path("configs/data_sync/packed_backup.json")


def _json(path: Path) -> dict:
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise SnapshotError("expected an object in the FX retirement controls")
    return value


def _digest(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _write(path: Path, value: dict) -> None:
    atomic_write_text(path, json.dumps(value, ensure_ascii=False) + "\n", durable=True, mode=0o600)


def _path_scope(repo: Path) -> tuple[Path, Path]:
    root = repo / "data_yahoo"
    handoff = guard_path(root)
    if not handoff or handoff["state"] != "active":
        raise SnapshotError("Yahoo working source is not under the enrolled E owner")
    physical = Path(handoff["destination"]) / "forex"
    if physical.resolve(strict=True) != physical or not physical.samefile(root / "forex"):
        raise SnapshotError("Yahoo FX working namespace changed")
    return root, physical


def _consumer_guard(repo: Path, paths: list[Path], *, quarantined=()) -> None:
    inodes = {(info.st_dev, info.st_ino) for path in quarantined for info in (path.stat(),)}
    if process_references_many([*paths, *quarantined], inode_keys=inodes,
                               immutable_regular_paths=not quarantined):
        raise SnapshotError("legacy FX baselines have active process references")
    if (any(artifact_service_references(paths, repo).values())
            or any(active_configuration_references_many(paths, repo).values())):
        raise SnapshotError("legacy FX baselines have a service, configuration or recovery hold")


def _cold_resolution():
    head = _json(COLD / "heads" / DATASET / "penguin.json")
    release = packed.resolve_packed_snapshot_id(COLD, DATASET, head["snapshot_id"], require_objects=False)
    if release.manifest_sha256 != head["manifest_sha256"]:
        raise SnapshotError("Yahoo D head changed")
    return release


def _object_signatures(release) -> dict:
    archive = release.manifest["archive"]
    return {row["relpath"]: list(stream._signature(packed._read_object_path(COLD, row["relpath"])))
            for row in [archive["inventory"], *archive["objects"]]}


def _capture(path: Path, pair: dict) -> dict:
    stamp = payload_info(path)
    reference = path.with_suffix(".parquet.source.json")
    baseline = _json(reference)["preserved_legacy"]
    if (stamp["nlink"] != 1 or path.is_symlink() or baseline["path"] != path.name
            or stamp["size"] != baseline["bytes"]):
        raise SnapshotError(f"not an exact single-link original: {path.name}")
    with ParquetSource(path, verify_cache=False) as source:
        if source.byte_sha256 != pair["other_generation_sha256"] or source.rows != int(pair["other_rows"]):
            raise SnapshotError(f"working FX source changed after the overlap audit: {path.name}")
        with pq.ParquetFile(path) as raw:
            legacy = raw.read(use_threads=False)
        current = pa.Table.from_batches(source.iter_batches(use_threads=False), schema=source.schema)
        if (not legacy.schema.equals(current.schema, check_metadata=True)
                or not pl.from_arrow(legacy).equals(pl.from_arrow(current))):
            raise SnapshotError(f"working FX rows or schema differ from the original: {path.name}")
    if payload_info(path) != stamp:
        raise SnapshotError(f"legacy FX original changed during capture: {path.name}")
    return {"name": path.name, "sha256": baseline["sha256"], "stat": stamp, "rows": source.rows,
            "ref": payload_info(reference), "generation": str(source.path), "manifest": source.before,
            "members": [[str(p), s] for p, s in zip(source.members, source.signatures, strict=True)]}


def prepare(repo: Path, evidence: Path, plan_path: Path) -> dict:
    root, physical = _path_scope(repo)
    workbook = evidence / "fx-pairs.csv"
    comparison = _json(evidence / "fx-comparison.json")
    pair_sha = sha256_file(workbook)
    if pair_sha != comparison["pair_inventory_sha256"]:
        raise SnapshotError("the FX comparison worklist changed")
    with workbook.open(newline="", encoding="utf-8") as handle:
        pairs = [row for row in csv.DictReader(handle) if row["canonical_selector_uses_main_only"] == "True"]
    if (not 1 <= len(pairs) <= 1024
            or any(not re.fullmatch("[A-Z]{6}", row["symbol"]) for row in pairs)
            or len({row["symbol"] for row in pairs}) != len(pairs)):
        raise SnapshotError("invalid FX recovery cohort")
    with (root / "forex/repair_report.csv").open(newline="", encoding="utf-8") as handle:
        repair = {row["code"] for row in csv.DictReader(handle)}
    if any(row["symbol"] in repair for row in pairs):
        raise SnapshotError("a Yahoo FX repair candidate overlaps the legacy retirement")
    files = {f"forex/{row['symbol']}_features.parquet": row for row in pairs}
    paths = [root / name for name in files]
    _consumer_guard(repo, paths)
    witnesses = {name: _capture(root / name, row) for name, row in files.items()}
    release = _cold_resolution()
    cold_policy = verify_cold_resilience(COLD, release, repo / BACKUP_POLICY)
    before = _object_signatures(release)

    def compare_original(name, raw):
        local = root / name
        witness = witnesses[name]
        if (hashlib.sha256(raw).hexdigest() != witness["sha256"] or raw != local.read_bytes()
                or payload_info(local) != witness["stat"]):
            raise SnapshotError(f"cold and working FX original differ: {name}")

    readback = stream.stream_members(COLD, release, names=files, consume=compare_original,
                                     maximum_file_bytes=2**20, maximum_total_bytes=320 * 2**20)
    if _object_signatures(release) != before or _path_scope(repo)[1] != physical:
        raise SnapshotError("cold objects or Yahoo E namespace changed during the dry run")
    retained = discover_sources(root / "forex")
    plan = {"contract": CONTRACT, "state": "dry_run_verified", "pair_inventory_sha256": pair_sha,
            "covered_series": len(retained), "working_root": str(physical), "old_files": witnesses,
            "snapshot_id": release.manifest["snapshot_id"], "manifest_sha256": release.manifest_sha256,
            "cold_member_readback": readback, "cold_policy": cold_policy, "cold_object_signatures": before,
            "candidate_allocated_bytes": sum(row["stat"]["allocated"] for row in witnesses.values()),
            "observed_at_utc": datetime.now(UTC).isoformat()}
    plan["fingerprint"] = _digest(plan)
    _write(plan_path, plan)
    return plan


def apply(repo: Path, plan_path: Path, fingerprint: str, *, source_owner) -> dict:
    plan = _json(plan_path)
    body = {key: value for key, value in plan.items() if key != "fingerprint"}
    if (plan.get("contract") != CONTRACT or plan.get("state") != "dry_run_verified"
            or fingerprint != plan.get("fingerprint") or fingerprint != _digest(body)):
        raise SnapshotError("retirement requires the exact dry run and unchanged generations")
    root, physical = _path_scope(repo)
    if physical != Path(plan["working_root"]):
        raise SnapshotError("Yahoo E authority changed since planning")
    files = plan["old_files"]
    names = [row["name"] for row in files.values()]
    if (not 1 <= len(names) <= 1024 or len(set(names)) != len(names)
            or {f"forex/{name}" for name in names} != set(files)
            or any(not re.fullmatch("[A-Z]{6}_features.parquet", name) for name in names)):
        raise SnapshotError("invalid exact legacy FX names")
    paths = [root / name for name in files]
    quarantine = physical.parent.parent / (".fx-baseline-quarantine-" + fingerprint[:16])
    receipt = plan_path.with_name("fx-baseline-retirement.json")
    if receipt.exists():
        previous = _json(receipt)
        if (previous.get("contract") == CONTRACT and previous.get("state") == "retired"
                and previous.get("fingerprint") == fingerprint and not quarantine.exists()
                and previous.get("files") == len(files)
                and all(not path.exists() and not path.is_symlink() for path in paths)
                and packed.resolve_packed_pin(COLD, Path(previous["cold_pin"]), expected_dataset=DATASET,
                                              require_objects=False).manifest_sha256 == plan["manifest_sha256"]):
            return previous
        raise SnapshotError("existing retirement journal requires reconciliation")
    if quarantine.exists() or quarantine.is_symlink():
        raise SnapshotError("existing FX retirement quarantine requires reconciliation")

    def save(state, **fields):
        value = {"contract": CONTRACT, "state": state, "plan": str(plan_path), "fingerprint": fingerprint,
                 "quarantine": str(quarantine), "snapshot_id": plan["snapshot_id"],
                 "observed_at_utc": datetime.now(UTC).isoformat(), **fields}
        _write(receipt, value)
        return value

    locks = COLD / ".local-state/locks"
    with ExitStack() as owners:
        owners.enter_context(source_owner(root))
        owners.enter_context(packed._try_publication_lock(locks / "publish-retention-global.lock", shared=True))
        owners.enter_context(packed._try_publication_lock(locks / "publish-yahoo-market.lock"))
        release = _cold_resolution()
        if (release.manifest_sha256 != plan["manifest_sha256"]
                or verify_cold_resilience(COLD, release, repo / BACKUP_POLICY) != plan["cold_policy"]
                or _object_signatures(release) != plan["cold_object_signatures"]):
            raise SnapshotError("the fixed D generation changed before retirement")
        if _path_scope(repo)[1] != physical:
            raise SnapshotError("the E generation changed before retirement")
        _consumer_guard(repo, paths)
        for path, row in zip(paths, files.values(), strict=True):
            if (payload_info(path) != row["stat"]
                    or payload_info(path.with_suffix(".parquet.source.json")) != row["ref"]
                    or payload_info(Path(row["generation"])) != row["manifest"]
                    or any(payload_info(Path(member)) != stamp for member, stamp in row["members"])):
                raise SnapshotError(f"the working FX generation advanced: {path.name}")

        # Enroll the existing exact snapshot in the same registry used by cold
        # retention. The pin contains metadata only and preserves older readers.
        from scripts.staged_source_lineage import _marker

        _marker(RETENTION)
        pin = RETENTION / "research-pins" / "yahoo-fx-baseline-retirement" / (release.manifest_sha256 + ".pin.json")
        pin.parent.mkdir(mode=0o700, exist_ok=True)
        if pin.parent.resolve(strict=True) != pin.parent:
            raise SnapshotError("cold recovery pin directory is redirected")
        if not pin.exists():
            packed.write_packed_pin(pin, release, exclusive=True)
        if packed.resolve_packed_pin(COLD, pin, expected_dataset=DATASET,
                                     require_objects=False).manifest_sha256 != release.manifest_sha256:
            raise SnapshotError("cold recovery pin differs from the approved generation")

        save("quarantine_intent", cold_pin=str(pin))
        quarantine.mkdir(mode=0o700)
        moved = []
        allocated = 0
        try:
            for row in files.values():
                source = physical / row["name"]
                target = quarantine / source.name
                source.rename(target)
                moved.append(target)
                stamp = payload_info(target)
                if stamp != {**row["stat"], "ctime_ns": stamp["ctime_ns"]}:
                    raise SnapshotError(f"quarantined FX inode differs: {source.name}")
                allocated += stamp["allocated"]
            packed._fsync_directory(physical)
            packed._fsync_directory(quarantine)
            selected = {logical_name(path): str(path) for path in discover_sources(root / "forex")}
            if (len(selected) != plan["covered_series"]
                    or any(selected.get(row["name"]) != row["generation"] for row in files.values())):
                raise SnapshotError("original FX reader selection changed during quarantine")
            _consumer_guard(repo, paths, quarantined=moved)
            if _object_signatures(release) != plan["cold_object_signatures"]:
                raise SnapshotError("D recovery objects changed during quarantine")
        except BaseException:
            for path in moved:
                if not (physical / path.name).exists():
                    path.rename(physical / path.name)
            packed._fsync_directory(physical)
            packed._fsync_directory(quarantine)
            save("aborted_before_unlink", cold_pin=str(pin))
            raise
        save("unlink_pending", cold_pin=str(pin), files=len(moved), planned_allocated_bytes=allocated)
        for path in moved:
            path.unlink()
        packed._fsync_directory(quarantine)
        quarantine.rmdir()
        packed._fsync_directory(quarantine.parent)
        return save("retired", cold_pin=str(pin), files=len(moved),
                    reclaimed_allocated_bytes=allocated, legacy_logical_bytes=plan["cold_member_readback"]["logical_bytes"],
                    verified_working_rows=sum(row["rows"] for row in files.values()),
                    working_series_after=len(selected), provider_calls=0)
