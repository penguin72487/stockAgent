#!/usr/bin/env python3
"""Build bounded website projections across current and archived training runs."""

from __future__ import annotations

import argparse
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import fcntl
import gzip
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import tarfile
import tempfile
import time
from zipfile import BadZipFile, ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import working_set_policy, workspace_volume
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from stockagent.data_sync.working_set_policy import on_demand_mounts
from stockagent.live import training_backtest_day, training_history as history, training_monitor as monitor, training_monitor_detail as detail
from scripts.refresh_training_monitor import REMOTE_COMMAND, enrolled_ssh


COLD = Path("/srv/stockagent-packed")
HOT = Path("/srv/stockagent-artifacts-hot")
SCOPES = ("markets", "ablations")
MIRROR_PREFIX = ("artifact-", "legacy-", "completed-")
MAX_REMOTE_BYTES = 64 * 1024**2


def training_path(raw):
    if not isinstance(raw, str) or not raw:
        return None
    parts = PurePosixPath(raw).parts
    if any(p == ".." for p in parts):
        return None
    for index, part in enumerate(parts):
        if part in SCOPES and (index == 0 or parts[index - 1] == "artifacts"):
            return "/".join(parts[index:])
    return None


class ColdSource:
    """Verify each selected logical original, without a full-pack recovery claim."""

    def __init__(self, root, resolved, logical, legacy, exits, *, native=False):
        self.root = root
        self.logical = logical
        self.source = "D 冷儲存"
        self.objects = {entry["sha256"]: entry for entry in resolved.manifest["archive"]["objects"]}
        self.exits = exits
        self.native = native
        self.packs = {}
        self.files = {}
        self.encodings = {}
        self.entries = {}
        manifest = resolved.manifest
        if legacy:
            archive = next((row for row in packed._iter_inventory(root, manifest)
                            if row.get("kind") == "file" and row["path"] == "legacy_archive_manifest.json"), None)
            if archive is None:
                raise packed.SnapshotError("legacy archive member inventory is absent")
            raw = self._packed_bytes(archive, 128 * 1024**2)
            if hashlib.sha256(raw).hexdigest() != manifest["metadata"].get("legacy_manifest_sha256"):
                raise packed.SnapshotError("legacy archive inventory differs from publication metadata")
            for row in json.loads(raw)["files"]:
                name = row["path"]
                if history.interesting(name):
                    self.files[name] = {"size": row["source"]["size"], "sha256": row["original_sha256"]}
                    self.encodings[name] = (row["encoded_path"], row["codec"])
            wanted = {value[0] for value in self.encodings.values()}
            self.entries = {row["path"]: row for row in packed._iter_inventory(root, manifest)
                            if row.get("kind") == "file" and row["path"] in wanted}
        else:
            self.files = {row["path"]: row for row in packed._iter_inventory(root, manifest)
                          if row.get("kind") == "file" and history.interesting(row["path"])}
            self.entries = self.files

    def _packed_bytes(self, row, limit):
        size = row["size"]
        if type(size) is not int or not 0 < size <= limit:
            return b""
        return b"".join(self.member_blocks(row))

    def member_blocks(self, row):
        size = row["size"]
        storage = row["storage"]
        if storage["kind"] == "chunks":
            digest, seen = hashlib.sha256(), 0
            for content in packed._iter_chunked_file(self.root, self.objects, row, native=self.native):
                digest.update(content)
                seen += len(content)
                yield content
            if seen != size or digest.hexdigest() != row["sha256"]:
                raise packed.SnapshotError("training projection member checksum mismatch")
            return
        digest = storage["object_sha256"]
        entry = self.objects[digest]
        path = packed._read_object_path(self.root, entry["relpath"])
        if storage["kind"] == "blob":
            from stockagent.data_sync.windows_cold_io import binary_reader, windows_path

            reader = binary_reader(path) if self.native and windows_path(path) is not None else path.open("rb")
            with reader as stream:
                yield from packed._verified_member_blocks(stream, size, row["sha256"])
            return
        if storage["kind"] != "pack" or entry.get("kind") != "pack":
            raise packed.SnapshotError("unsupported packed training member")
        if self.native and size >= 8 * 1024**2:
            from stockagent.data_sync.windows_cold_io import windows_path
            from stockagent.data_sync.windows_dedup_zip_io import binary_zip_members

            if windows_path(path) is not None:
                member = {"name": storage["member"], "size": size}
                with binary_zip_members([{"path": path, "expected_bytes": entry["bytes"], "members": [member]}],
                                        maximum_bytes=2 * 1024**3) as stream:
                    yield from packed._verified_member_blocks(stream, size, row["sha256"])
                return
        if digest not in self.packs:
            info = path.stat()
            if info.st_size != entry["bytes"]:
                raise packed.SnapshotError("training pack size differs from descriptor")
            self.packs[digest] = self.exits.enter_context(ZipFile(path))
        with self.packs[digest].open(storage["member"]) as stream:
            yield from packed._verified_member_blocks(stream, size, row["sha256"])

    def read(self, name, limit):
        if name not in self.files or self.files[name]["size"] > limit:
            return b""
        encoded, codec = self.encodings.get(name, (name, "raw"))
        row = self.entries.get(encoded)
        if row is None:
            raise packed.SnapshotError("training member is absent from the admitted packed inventory")
        data = self._packed_bytes(row, max(limit, row["size"]) if codec != "raw" else limit)
        if not self.encodings:
            return data
        if codec == "gzip":
            with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
                data = stream.read(limit + 1)
        elif codec == "zstd":
            result = subprocess.run(["zstd", "-q", "-d", "-c"], input=data, capture_output=True, timeout=30, check=True)
            data = result.stdout
        elif codec != "raw":
            raise packed.SnapshotError("unknown legacy training member codec")
        expected = self.files[name]
        if len(data) != expected["size"] or hashlib.sha256(data).hexdigest() != expected["sha256"]:
            raise packed.SnapshotError("legacy training original differs from its source hash")
        return data

    def returns(self, name):
        # Most historical folds already publish the much smaller daily return table.
        raw = self.read(name, 96 * 1024**2)
        return io.BytesIO(raw) if raw else None


def _remote_program(known, archive=None):
    modules = [(module.__name__, Path(module.__file__).read_text(encoding="utf-8"))
               for module in (working_set_policy, monitor, training_backtest_day, detail, history)]
    return f"""import gzip, json, sys, types
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
root = Path.cwd()
for name, source in {modules!r}:
    module = types.ModuleType(name)
    module.__file__ = str(root.joinpath(*name.split(".")).with_suffix(".py"))
    sys.modules[name] = module
    exec(compile(source, name, "exec"), module.__dict__)
history = sys.modules[{history.__name__!r}]
detail = sys.modules[{detail.__name__!r}]
# Use the enrolled, pinned report runtime. It includes the canonical report functions.
detail.ContinuousTxComparison(root)._reporting()
archive = {archive!r}
artifact_root = root / "artifacts"
if archive:
    artifact_root = (root / archive).resolve(strict=True)
    if not artifact_root.is_dir() or not artifact_root.is_relative_to(root / "artifacts" / "operations"):
        raise ValueError("training history archive is outside the enrolled operations tree")
known = {known!r}
def previous(logical, _, fingerprint):
    return {{"previous": fingerprint}} if fingerprint in known else None
items = []
for scope in ("markets", "ablations"):
    source = history.DirectorySource(artifact_root / scope, "Vast", scope)
    if archive:
        def build_run(entry):
            parent, fold_files = entry
            return list(history.build_training_records(source, previous, groups={{parent: fold_files}}))
        with ThreadPoolExecutor(max_workers=4) as pool:
            for records in pool.map(build_run, sorted(history._source_groups(source).items())):
                items.extend(records)
    else:
        items.extend(history.build_training_records(source, previous))
payload = json.dumps(items, separators=(",", ":"), allow_nan=False).encode()
sys.stdout.buffer.write(gzip.compress(payload, compresslevel=3))
""".encode()


def remote_records(target, port, identity, known, *, archive=None):
    ssh = enrolled_ssh(target, port, identity, (REMOTE_COMMAND,))
    done = subprocess.run(ssh, input=_remote_program(sorted(known), archive), capture_output=True,
                          timeout=240 if archive else 90, check=True)
    if len(done.stdout) > MAX_REMOTE_BYTES:
        raise ValueError("remote history envelope exceeds its bound")
    with gzip.GzipFile(fileobj=io.BytesIO(done.stdout)) as stream:
        raw = stream.read(2 * MAX_REMOTE_BYTES + 1)
    if len(raw) > 2 * MAX_REMOTE_BYTES:
        raise ValueError("decoded remote history exceeds its bound")
    return json.loads(raw)


def record_id(record):
    fold_proof = [(fold["fold"], fold["summary"], fold.get("loss"), fold.get("log_nav")) for fold in record["folds"]]
    raw = json.dumps([record["logical"], record["manifest_sha"], fold_proof], separators=(",", ":"), allow_nan=False)
    return "h-" + hashlib.sha256(raw.encode()).hexdigest()[:32]


class Catalog:
    def __init__(self, root):
        self.root = root
        self.stamp = datetime.now(UTC).isoformat()
        self.rows = {}
        self.cached = {}
        cache = monitor._read_json(root / "sources.json", limit=history.MAX_INDEX_BYTES)
        self.previous = cache.get("rows", {}) if cache.get("version") == history.PROJECTION_VERSION else {}
        self.previous_cold = cache.get("cold", {}) if cache.get("version") == history.PROJECTION_VERSION else {}
        self.cold = {}
        self.stats = {"local": {"state": "scanning"}, "vast": {"state": "waiting"}, "cold": {"state": "waiting"}}
        old_index = monitor._read_json(root / "index.json", limit=history.MAX_INDEX_BYTES)
        self.retained = {row["id"]: row for row in old_index.get("rows", [])
                         if history.RUN_KEY.fullmatch(row.get("id", "")) and (self.root / "runs" / (row["id"] + ".json")).is_file()}
        self.rejected = {}

    def reuse(self, _, __, fingerprint):
        current = self.cached.get(fingerprint) or self.previous.get(fingerprint)
        return {"previous": fingerprint} if current and (self.root / "runs" / (current["id"] + ".json")).is_file() else None

    def add(self, record):
        if "previous" in record:
            fingerprint = record["previous"]
            saved = self.cached.get(fingerprint) or self.previous[fingerprint]
            self.cached[fingerprint] = saved
            row = saved["row"]
            old = self.rows.get(row["id"])
            self.rows[row["id"]] = {**row, "sources": sorted(set(row["sources"]) | set((old or {}).get("sources", [])))}
            return fingerprint
        path = PurePosixPath(record["logical"])
        run = record_id(record)
        study = path.parts[1] if len(path.parts) > 1 else path.name
        title = "/".join(path.parts[2:]) or study
        entry = {"id": run, "name": title, "study": study, "location": str(path), "dataset": record["dataset"],
                 "fold_ids": [fold["fold"] for fold in record["folds"]],
                 "loss_folds": sum(bool(fold.get("loss")) for fold in record["folds"]),
                 "return_folds": sum(bool(fold["summary"]["scopes"]) for fold in record["folds"]),
                 "sources": [record["source"]], "live_key": history.live_key_for_path(str(path)),
                 **{key: record[key] for key in ("model", "family", "clock", "started_at")}}
        previous = self.rows.get(run)
        if previous:
            entry["sources"] = sorted(set(previous["sources"] + entry["sources"]))
        self.rows[run] = entry
        record = {**record, "id": run, "name": title, "observed_at": self.stamp, "live_key": entry["live_key"]}
        if previous is None:
            history.write_history_projection(self.root, record)
        identity = record["fingerprint"]
        self.cached[identity] = {"id": run, "row": entry}
        return identity

    def publish(self):
        rows = sorted({**self.retained, **self.rows}.values(), key=lambda row: (row["started_at"] or "", row["study"], row["name"]), reverse=True)
        atomic_write_json(self.root / "index.json", {"contract": history.CATALOG_CONTRACT, "observed_at": self.stamp,
                                                    "rows": rows, "sources": self.stats}, compact=True)
        atomic_write_json(self.root / "sources.json", {"version": history.PROJECTION_VERSION, "rows": self.cached,
                                                      "cold": self.cold}, compact=True)
        atomic_write_json(self.root / "unreadable.json", {"checked_at": self.stamp, "sources": self.rejected}, compact=True)


def record_cold(catalog, *, root=COLD):
    packed._check_packed_read_authority(root)
    dataset_ids = sorted(path.name for path in (root / "heads").iterdir() if path.name.startswith(MIRROR_PREFIX))
    archived_heads = root / "head-history/heads"
    previous_heads = sorted(head for dataset in dataset_ids for head in (archived_heads / dataset).glob("*/*.json"))
    selections = [(dataset, None) for dataset in dataset_ids] + [(head.parent.parent.name, head) for head in previous_heads]
    candidates = failed = inspected = 0
    seen = set()
    catalog.stats["cold"] = {"state": "scanning", "inspected": 0, "total": len(selections), "unreadable": 0}
    for dataset, publication in selections:
        try:
            if publication is None:
                resolved = packed.resolve_latest_packed(root, dataset, require_objects=False)
            else:
                head = monitor._read_json(publication)
                resolved = packed.resolve_packed_snapshot_id(root, dataset, head["snapshot_id"], require_objects=False)
                if resolved.manifest_sha256 != head.get("manifest_sha256"):
                    raise packed.SnapshotError("historical head does not bind the selected manifest")
            if resolved.manifest_sha256 in seen:
                continue
            seen.add(resolved.manifest_sha256)
            metadata = resolved.manifest.get("metadata", {})
            logical = training_path(metadata.get("artifact_relative_root") or metadata.get("source_relative_root"))
            if not logical:
                continue
            candidates += 1
            inventory = resolved.manifest["archive"]["inventory"]["sha256"]
            key = inventory + ":" + logical
            previous = catalog.previous_cold.get(key)
            if previous is not None and all(catalog.reuse(None, None, item) for item in previous):
                for item in previous:
                    catalog.add({"previous": item})
                catalog.cold[key] = previous
                continue
            with ExitStack() as stack:
                # The existing read lease prevents retirement while selected bytes are observed.
                stack.enter_context(packed._existing_packed_publication_owner(root, shared=True))
                source = ColdSource(root, resolved, logical, metadata.get("transport_role") == "legacy-quarantine-archive", stack)
                catalog.cold[key] = [catalog.add(record) for record in history.build_training_records(source, catalog.reuse)]
        except (OSError, ValueError, KeyError, TypeError, BadZipFile, packed.SnapshotError, subprocess.SubprocessError) as error:
            failed += 1
            key = dataset if publication is None else f"{dataset}/{publication.name}"
            catalog.rejected[key] = {"kind": type(error).__name__, "detail": str(error)[:300]}
        finally:
            inspected += 1
            if inspected % 24 == 0:
                catalog.stats["cold"].update(inspected=inspected, training_scopes=candidates, unreadable=failed)
                catalog.publish()
                print(json.dumps({"cold_checked": inspected, "training_scopes": candidates,
                                  "runs": len(catalog.rows), "unreadable": failed}), flush=True)
    catalog.stats["cold"].update(state="partial" if failed else "ready", inspected=inspected, training_scopes=candidates, unreadable=failed)


def _covered_folds(catalog):
    covered = {}
    for run in {**catalog.retained, **catalog.rows}:
        record = monitor._read_json(catalog.root / "runs" / (run + ".json"), limit=history.MAX_RUN_BYTES)
        for fold in record.get("folds", []):
            key = (record["logical"], fold["fold"])
            covered.setdefault(key, []).append((record.get("manifest_sha"), {token for token in fold["identity"] if isinstance(token, str)}))
    return covered


def _bulk_selection(index, covered):
    from types import SimpleNamespace
    from stockagent.data_sync.bulk_archive import safe_member

    files = {row["path"]: row for row in index["rows"]
             if row.get("kind") == "file" and history.interesting(row["path"])}
    by_directory = {}
    by_run_curve = {}
    for name in files:
        path = PurePosixPath(name)
        by_directory.setdefault(str(path.parent), {})[path.name] = name
        if path.name == "epoch_curve.jsonl" and path.parent.name.startswith("train_"):
            by_run_curve.setdefault(str(path.parent.parent), []).append(name)
    needed = set()
    selected = {}
    for parent, folds in history._source_groups(SimpleNamespace(files=files)).items():
        if training_path(parent) is None:
            continue
        names = by_directory.get(parent, {})
        manifest = next((files[names[name]]["sha256"] for name in ("run_manifest.json", "training_manifest.json") if name in names), None)
        unverified = []
        for number, members in folds.items():
            if ("metrics.json" not in members or not any(key in members for key in
                    ("daily_portfolio_returns.parquet", "daily_portfolio_returns.csv", "test_backtest.npz"))
                    or ("fold_complete.json" not in members and "summary.json" not in names)):
                continue
            hashes = {files[members[key]]["sha256"] for key in ("fold_complete.json", "metrics.json") if key in members}
            if any((manifest is None or manifest == old) and hashes <= checked for old, checked in covered.get((parent, number), [])):
                continue
            unverified.append(members)
        if not unverified:
            continue
        for name in names.values():
            if not name.endswith(".png"):
                needed.add(name)
        needed.update(by_run_curve.get(parent, ()))
        for members in unverified:
            wanted = set(members) - {"model.pt", "checkpoint_best.pt", "equity_curve_log.png", "annual_report.txt"}
            if {"daily_portfolio_returns.parquet", "daily_portfolio_returns.csv"} & wanted:
                wanted.discard("test_backtest.npz")
            needed.update(members[leaf] for leaf in wanted)
            selected.update((name, files[name]) for name in members.values())
    selected.update((name, files[name]) for name in needed)
    lookup = {row["path"]: row for row in index["rows"] if row.get("kind") == "file"}
    exact = {}
    for name in needed:
        original = name
        safe_member(name)
        visited = {name}
        while lookup[original].get("hardlink_to"):
            original = safe_member(lookup[original]["hardlink_to"])
            if original in visited:
                raise packed.SnapshotError("cycle in the archived file inventory")
            visited.add(original)
        exact[name] = original
    return {name: lookup[name] for name in set(exact.values())}, exact, selected


def _read_bulk_tar(source, carriers, remaining, destination):
    want = len(remaining)
    with subprocess.Popen(["zstd", "-d", "-q", "-c"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as decoder:
        def feed():
            copied, last = 0, time.monotonic()
            try:
                for row in carriers:
                    for chunk in source.member_blocks(row):
                        decoder.stdin.write(chunk)
                        copied += len(chunk)
                        if time.monotonic() - last >= 20:
                            print(json.dumps({"bulk_compressed_bytes": copied, "target_members": want}), flush=True)
                            last = time.monotonic()
            except BrokenPipeError:
                if remaining:
                    raise
            finally:
                try:
                    decoder.stdin.close()
                except BrokenPipeError:
                    pass

        with ThreadPoolExecutor(max_workers=1) as feeder:
            pipe = feeder.submit(feed)
            try:
                from stockagent.data_sync.bulk_archive import safe_member

                with tarfile.open(fileobj=decoder.stdout, mode="r|", bufsize=4 * 1024**2) as archive:
                    for member in archive:
                        name = safe_member(member.name)
                        if name not in remaining:
                            continue
                        row = remaining[name]
                        if not member.isfile() or member.size != row["size"]:
                            raise packed.SnapshotError("bulk training member differs from its inventory")
                        target = destination / name
                        target.parent.mkdir(parents=True, exist_ok=True)
                        with archive.extractfile(member) as stream, target.open("xb") as out:
                            for data in packed._verified_member_blocks(stream, row["size"], row["sha256"]):
                                out.write(data)
                        del remaining[name]
                        if not remaining:
                            break
            finally:
                decoder.stdout.close()
                if decoder.poll() is None:
                    decoder.terminate()
            pipe.result()
    if remaining:
        raise packed.SnapshotError(f"{len(remaining)} selected bulk training members were not recovered")


def record_bulk(catalog, *, root=COLD):
    from stockagent.data_sync.bulk_archive import validate_parts_plan

    enrolled = sorted(p.name for p in (root / "heads").iterdir()
                      if p.name.startswith(("legacy-vast-bulk-ablations-", "legacy-vast-bulk-markets-")))
    prior = None
    catalog.stats["bulk"] = {"state": "scanning", "checked": 0, "total": len(enrolled), "unreadable": 0, "deferred": 0}
    catalog.publish()
    for dataset in enrolled:
        try:
            resolved = packed.resolve_latest_packed(root, dataset, require_objects=False)
            key = f"bulk:{resolved.manifest_sha256}"
            cached = catalog.previous_cold.get(key)
            if cached is not None and all(catalog.reuse(None, None, value) for value in cached):
                catalog.cold[key] = [catalog.add({"previous": value}) for value in cached]
                continue
            with ExitStack() as stack:
                source = ColdSource(root, resolved, "", False, stack, native=root == COLD)
                entries = {row["path"]: row for row in packed._iter_inventory(root, resolved.manifest) if row["kind"] == "file"}
                raw = source._packed_bytes(entries["member_inventory.json"], 512 * 1024**2)
                meta = resolved.manifest["metadata"]
                if hashlib.sha256(raw).hexdigest() != meta["member_inventory_sha256"]:
                    raise packed.SnapshotError("bulk original-member inventory has changed")
                if prior is None:
                    prior = _covered_folds(catalog)
                remaining, aliases, files = _bulk_selection(json.loads(raw), prior)
                del raw
                if not remaining:
                    catalog.cold[key] = []
                    continue
                plan = source._packed_bytes(entries["compressed_parts.json"], history.MAX_CONTROL_BYTES)
                if hashlib.sha256(plan).hexdigest() != meta["compressed_parts_sha256"]:
                    raise packed.SnapshotError("bulk carrier order differs from its publication")
                plan = json.loads(plan)
                validate_parts_plan(plan)
                if plan["compressed_sha256"] != meta["compressed_sha256"]:
                    raise packed.SnapshotError("bulk carrier source differs")
                carriers = [entries[row["path"]] for row in plan["parts"]]
                if any((row["size"], row["sha256"]) != (part["bytes"], part["sha256"])
                       for row, part in zip(carriers, plan["parts"], strict=True)):
                    raise packed.SnapshotError("bulk carrier does not match its bounded part")
                config = workspace_volume.configuration()
                workspace = Path(config['mount_point'])
                scratch = workspace / '.training-history'
                if scratch.resolve(strict=True) != scratch or scratch.stat().st_dev != workspace.stat().st_dev:
                    raise packed.SnapshotError('bulk training scratch is outside its enrolled E filesystem')
                block = os.statvfs(scratch).f_frsize
                bytes_needed = sum(row["size"] for row in remaining.values())
                growth = sum(((row['size'] + block - 1) // block) * block for row in remaining.values())
                growth += block * sum(name.count('/') + 2 for name in aliases)
                with workspace_volume.reserve_write(growth, key=f'training-history-bulk-{resolved.manifest_sha256[:16]}',
                                                    c=config), tempfile.TemporaryDirectory(
                                                        prefix='.training-history-bulk-', dir=scratch) as work:
                    destination = Path(work)
                    print(json.dumps({"bulk": dataset, "selected_members": len(remaining), "selected_bytes": bytes_needed}), flush=True)
                    _read_bulk_tar(source, carriers, remaining, destination)
                    for name, original in aliases.items():
                        if name != original:
                            target = destination / name
                            target.parent.mkdir(parents=True, exist_ok=True)
                            os.link(destination / original, target)
                    observed = history.DirectorySource(destination, "D 大宗封存")
                    # Use the authenticated original inventory for model paths
                    # and exact identity, even though no weights were extracted.
                    observed.files.update(files)
                    catalog.cold[key] = [catalog.add(record) for record in history.build_training_records(observed, catalog.reuse)]
        except CapacityDeferred as error:
            catalog.stats['bulk']['deferred'] += 1
            catalog.rejected[dataset] = {'kind': 'CapacityDeferred', 'detail': str(error)[:300]}
        except (OSError, ValueError, TypeError, KeyError, BadZipFile, tarfile.TarError, packed.SnapshotError, subprocess.SubprocessError) as error:
            catalog.rejected[dataset] = {"kind": type(error).__name__, "detail": str(error)[:300]}
            catalog.stats["bulk"]["unreadable"] += 1
            print(json.dumps({"bulk": dataset, "error": type(error).__name__, "detail": str(error)[:180]}), flush=True)
        finally:
            catalog.stats["bulk"]["checked"] += 1
            catalog.publish()
    bulk = catalog.stats['bulk']
    bulk['state'] = 'partial' if bulk['unreadable'] else 'waiting' if bulk['deferred'] else 'ready'


def local_history_sources():
    on_demand = on_demand_mounts()
    for folder, label in ((ROOT / "artifacts", "本機"), (HOT, "本機熱存")):
        for scope in SCOPES:
            yield history.DirectorySource(folder / scope, label, scope, on_demand=on_demand)


def refresh(output, target, port, identity, *, skip_cold=False, include_bulk=False, remote_archive=None):
    catalog = Catalog(output)
    skipped = set()
    for source in local_history_sources():
        skipped.update(source.skipped_mounts)
        for record in history.build_training_records(source, catalog.reuse):
            catalog.add(record)
    catalog.stats["local"].update(state="ready", runs=len(catalog.rows), on_demand_workspaces_skipped=len(skipped))
    catalog.publish()
    lanes = [("vast", None)]
    if remote_archive:
        lanes.append(("vast_archive", remote_archive))
    known = {key for key, item in catalog.previous.items() if item["row"]["sources"] == ["Vast"]
             and catalog.reuse(None, None, key)}
    for lane, archive in lanes:
        try:
            records = remote_records(target, port, identity, known, archive=archive)
            for record in records:
                catalog.add(record)
            catalog.stats[lane] = {"state": "ready", "records": len(records)}
        except (OSError, EOFError, ValueError, subprocess.SubprocessError) as error:
            print(f"Training history feed {lane}: {type(error).__name__}", file=sys.stderr)
            for key, item in catalog.previous.items():
                if "Vast" in item["row"]["sources"] and catalog.reuse(None, None, key):
                    catalog.add({"previous": key})
            catalog.stats[lane] = {"state": "unreachable"}
        catalog.publish()
    if not skip_cold:
        try:
            record_cold(catalog)
        except (OSError, packed.SnapshotError):
            for item in catalog.previous_cold.values():
                for key in item:
                    if catalog.reuse(None, None, key):
                        catalog.add({"previous": key})
            catalog.stats["cold"]["state"] = "unreachable"
    if include_bulk:
        catalog.publish()
        record_bulk(catalog)
    catalog.publish()
    print(json.dumps({"runs": len(catalog.rows), "folds": sum(len(row["fold_ids"]) for row in catalog.rows.values()),
                      "sources": catalog.stats}, ensure_ascii=False), flush=True)


def populate_local_day_details(output):
    catalog = Catalog(output)
    count = rows = 0
    for source in local_history_sources():
        for record in history.build_training_records(source):
            if not any(fold.get("days") for fold in record["folds"]):
                continue
            run = record_id(record)
            if run not in catalog.retained:
                continue
            saved = monitor._read_json(output / "runs" / f"{run}.json", limit=history.MAX_RUN_BYTES)
            if saved.get("fingerprint") != record["fingerprint"]:
                continue
            for fold in record["folds"]:
                if days := fold.get("days"):
                    training_backtest_day.write_day_projection(output, run, fold["fold"], record["fingerprint"], days)
                    count += 1
                    rows += len(days)
    print(json.dumps({"folds": count, "account_days": rows}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=history.HISTORY_ROOT)
    parser.add_argument("--target")
    parser.add_argument("--port", type=int)
    parser.add_argument("--identity", type=Path)
    parser.add_argument("--remote-archive", default=os.environ.get("STOCKAGENT_TRAINING_HISTORY_REMOTE_ARCHIVE"))
    parser.add_argument("--skip-cold", action="store_true")
    parser.add_argument("--include-bulk", action="store_true")
    operation = parser.add_mutually_exclusive_group()
    operation.add_argument("--migrate-projections", action="store_true")
    operation.add_argument("--bulk-only", action="store_true")
    operation.add_argument("--day-details-only", action="store_true")
    args = parser.parse_args()
    if args.remote_archive:
        archive = PurePosixPath(args.remote_archive)
        if (archive.is_absolute() or ".." in archive.parts or len(archive.parts) < 3
                or archive.parts[:2] != ("artifacts", "operations")):
            parser.error("the remote history archive must be relative to artifacts/operations")
    if not (args.migrate_projections or args.bulk_only or args.day_details_only) and (not re.fullmatch(r"[A-Za-z0-9_]+@[A-Za-z0-9.-]+", args.target or "")
            or not 1 <= (args.port or 0) <= 65535 or not args.identity or not args.identity.is_absolute()):
        parser.error("use the enrolled training SSH endpoint")
    args.output.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (args.output / "writer.lock").open("ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("Training history projection already in progress", flush=True)
            return
        if args.migrate_projections:
            print(json.dumps({"migrated": history.migrate_history_projections(args.output)}), flush=True)
            return
        if args.day_details_only:
            populate_local_day_details(args.output)
            return
        if args.bulk_only:
            catalog = Catalog(args.output)
            catalog.cached.update(catalog.previous)
            catalog.cold.update(catalog.previous_cold)
            prior_index = monitor._read_json(args.output / "index.json", limit=history.MAX_INDEX_BYTES)
            catalog.stats.update(prior_index.get("sources", {}))
            rejected = monitor._read_json(args.output / "unreadable.json")
            catalog.rejected.update({key: value for key, value in rejected.get("sources", {}).items()
                                     if not key.startswith("legacy-vast-bulk-")})
            record_bulk(catalog)
            catalog.publish()
            return
        refresh(args.output, args.target, args.port, args.identity, skip_cold=args.skip_cold, include_bulk=args.include_bulk,
                remote_archive=args.remote_archive)


if __name__ == "__main__":
    main()
