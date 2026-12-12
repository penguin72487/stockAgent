#!/usr/bin/env python3
"""Retire exactly the two retired rollback names of the same raw TW signal inode.

Reuse the offline replay and paper maintenance owners; do not touch the live
journal, today's tail, any archive, or other files in the candidate roots.
"""
from __future__ import annotations

import argparse
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import time
from urllib.request import urlopen
import uuid

from downloader.artifact_io import atomic_write_json
from scripts import publish_tw_closed_signal_history as cold
from scripts import run_offline_replay_pair_migration as offline
from scripts.audit_tw_day_trade_restart import committed_financial_fence
from scripts.retire_tw_signal_tier_original import now, windows_c_available_bytes
from stockagent.data_sync import offline_candidate, windows_cold_io, workspace_volume
from stockagent.data_sync.materialized_cache import process_references_many
from stockagent.live import paper_journal as journal, paper_signal_tiering as tier
from stockagent.live.day_trade_maintenance import control_lease

LIVE = cold.ROOT / "service_data/live"
ALIASES = (LIVE / "official-close-settlement-atvdxj97/ledger/signals.jsonl",
           LIVE / "tw_day_trade_unit_mgda_projection_l1.addition.s06xjidx/signals.jsonl")
CANDIDATE_ROOTS = (ALIASES[0].parent.parent, ALIASES[1].parent)
CONTRACT = "verified_D_prefix_retired_signal_aliases_v1"
SIZE = 147_072_150_901
DIGEST = "2f8a0b55c127cf95ef7f4b01b3d41ec9ff6f545031452f3ffa6bb848616217d9"
STAT_FMT = "%d %i %s %b %h %y %z"


def validate_aliases(paths, live, *, count=2, gen=None):
    current = []
    for path in paths:
        info = path.lstat()
        identity = journal._generation(info)
        if (path.resolve(strict=True) != path or not stat.S_ISREG(info.st_mode)
                or os.path.samestat(info, live.lstat()) or info.st_dev != live.stat().st_dev
                or info.st_nlink != count or info.st_size != SIZE or not info.st_blocks
                or gen is not None and gen != identity[:4]):
            raise ValueError("retired alias is active, redirected, unexpected, changed, or has other hardlinks")
        current.append((identity, info.st_blocks * 512))
    if len(set(current)) != 1:
        raise ValueError("retired aliases do not name one exact inode")
    return current[0]


def file_proofs(raw_log, d_log, live, plan):
    generation, allocated = validate_aliases(ALIASES, live)
    if any(journal.managed(path) for path in ALIASES):
        raise ValueError("refuse to treat a managed journal as a raw alias")
    raw = cold.read_stable_bytes(raw_log, maximum=128 << 10)
    observed = subprocess.run(["stat", "-Lc", STAT_FMT, "--", str(ALIASES[0])],
                              check=True, capture_output=True, text=True, timeout=5).stdout.rstrip("\n")
    if raw.decode().splitlines() != [f"before: {observed}", f"{DIGEST}  {ALIASES[0]}", f"after: {observed}"]:
        raise ValueError("no full raw-file SHA for the unchanged C inode")
    d_bytes = cold.read_stable_bytes(d_log, maximum=128 << 10)
    proof = json.loads(d_bytes.splitlines()[-1])
    if (proof.get("state") != "verified_exact_D_signal_prefix" or proof.get("scope") != cold.DATASET
            or proof.get("logical_prefix_bytes") != SIZE or proof.get("logical_prefix_sha256") != DIGEST
            or proof.get("closed_base_sha256") != plan["logical_sha256"]
            or proof.get("closed_base_bytes") != plan["sealed_prefix_bytes"]
            or proof.get("base_member") != Path(plan["archive"]).parent.name
            or proof.get("independent_D_to_E_decode") is not True or proof.get("raw_materialized") is not False
            or proof.get("live_and_old_signal_files_used") is not False
            or not 0 <= time.time() - proof["observed_at_epoch"] < 3600):
        raise ValueError("no fresh independent D-to-E logical recovery of these exact C bytes")
    if validate_aliases(ALIASES, live) != (generation, allocated):
        raise OSError("C alias inode changed during proof admission")
    return generation, allocated, proof, {"raw": hashlib.sha256(raw).hexdigest(),
                                           "D": hashlib.sha256(d_bytes).hexdigest()}


def _service_snapshot():
    units = ("stockagent-tw-day-trade-simulation.service", "stockagent-public-dashboards.service",
             "stockagent-discord-bot.service")
    raw = subprocess.run(["systemctl", "show", "-p", "Id", "-p", "ActiveState", "-p", "MainPID", *units],
                         check=True, capture_output=True, text=True, timeout=8).stdout
    rows = {row["Id"]: row for block in raw.strip().split("\n\n") if block
            for row in [dict(line.split("=", 1) for line in block.splitlines())]}
    if set(rows) != set(units) or any(row["ActiveState"] != "active" or int(row["MainPID"]) <= 0
                                    for row in rows.values()):
        raise OSError("canonical paper/public/Discord processes are not all running")
    return {key: int(row["MainPID"]) for key, row in rows.items()}


def _dashboard_signature():
    calls = {"published_signals": ("published-signals", "rows"),
             "positions": ("positions?date=2026-11-19&limit=32", "rows"),
             "minutes": ("history?range=1d&start_date=2026-11-19&end_date=2026-11-19&resolution=1m", "minute_series")}

    def read(item):
        key, (route, field) = item
        maximum = 16 << 20
        try:
            with urlopen("http://127.0.0.1:8770/tw-day-trade/api/"+route, timeout=30) as response:
                raw = response.read(maximum+1)
        except OSError as error:
            raise OSError(f"paper dashboard parity read failed for {key}") from error
        if len(raw) > maximum:
            raise ValueError("public parity response exceeds sampled date scope")
        data = json.loads(raw)
        rows = data.get(field)
        if not isinstance(rows, list) or not rows or data.get("production_order_possible") is not False:
            raise ValueError("public parity response is not a nonempty paper data readback")
        body = json.dumps([rows, data.get("total"), data.get("session_date"), data.get("session_dates"),
                           data.get("history_contract")],
                          sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
        return key, {"rows_or_series": len(rows), "sha256": hashlib.sha256(body).hexdigest()}

    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        return dict(pool.map(read, calls.items()))


def _committed_signal_readset(live, base):
    """Probe both storage tiers of the same live immutable signal generation.

    The public publish feed and the historical detail index have different
    lifecycles. Bind the accepted journal directly even if that index is cold.
    """
    width = 64 << 10
    offsets = sorted({0, max(0, base.sealed_prefix_bytes-width), max(0, base.size-width)})
    result = {}
    for offset in offsets:
        with journal.open_paper_journal_range(live, minimum_offset=offset) as reader:
            reader.seek(offset)
            value = reader.read(min(width, base.size-offset))
        if len(value) != min(width, base.size-offset):
            raise OSError("committed live signal read returned a shorter range")
        result[str(offset)] = hashlib.sha256(value).hexdigest()
    if (journal._pointer(live) != base.pointer or journal._generation(live.lstat()) != base.generation):
        raise OSError("live signal committed head changed during parity read")
    return {"head": base.head, "source_generation": list(base.generation), "ranges": result}


def _guard_references(paths, generation):
    offline._consumer_guard(*CANDIDATE_ROOTS)
    if process_references_many(paths, inode_keys={generation[:2]}):
        raise BlockingIOError("the retired raw inode is still open or mapped")


def _available(path):
    result = os.statvfs(path)
    return result.f_bavail * result.f_frsize


def _D_objects(store, fixed, *, verify):
    archive = fixed.manifest["archive"]
    inventory = [archive["inventory"], *archive["objects"]]
    members = {}
    for row in inventory:
        path = store / row["relpath"]
        info = path.lstat()
        if (path.resolve(strict=True) != path or info.st_dev != store.stat().st_dev
                or not stat.S_ISREG(info.st_mode) or info.st_size != row["bytes"]):
            raise ValueError("retirement recovery object is not the original D filesystem member")
        members[path] = {"relative": row["relpath"], "sha256": row["sha256"],
                         "generation": list(journal._generation(info))}
    if verify:
        paths = sorted(members)
        for start in range(0, len(paths), windows_cold_io.MAX_HASH_BATCH_MEMBERS):
            observed = windows_cold_io.hash_many(paths[start:start+windows_cold_io.MAX_HASH_BATCH_MEMBERS])
            if any(observed[path] != members[path]["sha256"] for path in observed):
                raise ValueError("D object changed after independent logical recovery")
        if any(list(journal._generation(path.lstat())) != item["generation"] for path, item in members.items()):
            raise OSError("D object generation changed during native readback")
    return sorted(members.values(), key=lambda item: item["relative"])


def perform(work, raw_log, d_log, *, apply_plan=None):
    if not (now().hour >= 15 or now().hour < 6):
        raise BlockingIOError("old signal retirement is restricted to off-session maintenance")
    _, plan, live, _ = tier._plan(work)
    finished = work / "old-signal-alias-retirement.json"
    if os.path.lexists(finished):
        raise FileExistsError("preserve the old-signal retirement journal; no repeated unlink")
    gen, allocated, proof, logs = file_proofs(raw_log, d_log, live, plan)
    snapshot_id, manifest_sha = proof["snapshot_id"], proof["manifest_sha256"]
    quiet = _service_snapshot()
    financial = committed_financial_fence(live.parent)
    base = journal.JournalSnapshot(live, minimum_offset=plan["sealed_prefix_bytes"]-1)
    if (not base.extends(plan["head"]["sha256"], plan["sealed_prefix_bytes"])
            or list(base.generation) != financial["journals"][live.name]):
        raise OSError("the live paper book is not bound to the original accepted prefix")
    store, fixed = cold._fixed_release(snapshot_id, manifest_sha)
    objects = _D_objects(store, fixed, verify=apply_plan is None)
    baseline = _dashboard_signature() if apply_plan else None
    signal_readset = _committed_signal_readset(live, base) if apply_plan else None
    workspace = workspace_volume.path("migration", create=False)
    with ExitStack() as locks:
        offline._owner(locks, workspace / "offline-replay-pairs-v1/owner.lock")
        locks.enter_context(control_lease(owner="retired-tw-signal-aliases", timeout_seconds=5.))
        locks.enter_context(cold.packed._try_publication_lock(workspace / "cold-install-write-owner.lock"))
        store, fixed = cold._fixed_release(snapshot_id, manifest_sha)
        accepted = cold._prior(work / cold.D_ACCEPTED)
        if (accepted is None or (accepted["snapshot_id"], accepted["manifest_sha256"]) != (snapshot_id, manifest_sha)
                or accepted["anchor"]["manifest_sha256"] != proof["base_manifest_sha256"]):
            raise OSError("the accepted fixed D archive advanced; plan a new exact readback")
        cold._selected_inventory(store, fixed, accepted["members"], accepted["members"])
        if _D_objects(store, fixed, verify=False) != objects:
            raise OSError("physical D object identity changed at the retirement boundary")
        _guard_references(ALIASES, gen)
        if validate_aliases(ALIASES, live) != (gen, allocated) or committed_financial_fence(live.parent) != financial:
            raise OSError("source or live financial generation changed after reference checks")
        st = ALIASES[0].lstat()
        metadata = {"mode": stat.S_IMODE(st.st_mode), "uid": st.st_uid, "gid": st.st_gid,
                    "mtime_ns": st.st_mtime_ns, "xattrs_base64": {
                        k: b64encode(os.getxattr(ALIASES[0], k, follow_symlinks=False)).decode()
                        for k in os.listxattr(ALIASES[0], follow_symlinks=False)}}
        selection = {"contract": CONTRACT, "aliases": [str(path) for path in ALIASES], "generation": list(gen),
                     "allocated_bytes": allocated, "original_metadata": metadata,
                     "logical_bytes": SIZE, "logical_sha256": DIGEST, "snapshot_id": snapshot_id,
                     "D_manifest_sha256": manifest_sha, "D_verified_objects": objects, "proof_log_sha256": logs}
        if apply_plan is None:
            out = work / f"old-signal-alias-dry-run-{uuid.uuid4().hex}.json"
            eligible = {"state": "eligible", "selection": selection, "observed_at": now().isoformat(),
                        "observed_live_state_revision": financial["state_revision"]}
            atomic_write_json(out, eligible, durable=True)
            return {**eligible, "receipt": str(out), "reclaimed_C_allocated_bytes": 0}
        approved, _, _ = cold.control(apply_plan)
        if apply_plan.parent != work or approved.get("state") != "eligible" or approved.get("selection") != selection:
            raise ValueError("apply does not match the exact non-referenced dry-run selection")
        # Register the same fixed read set as the original offline reader.
        reader = offline_candidate.bind_reader(store, cold.DATASET, manifest_sha, ALIASES[0],
                                               fixed_snapshot_id=snapshot_id)
        new = uuid.uuid4().hex
        hidden = tuple(path.with_name(f".retired-signal-{new}.quarantine") for path in ALIASES)
        addresses = [path.with_name(path.name+".cold-restore.json") for path in ALIASES]
        if any(os.path.lexists(path) for path in (*hidden, *addresses)):
            raise FileExistsError("preserve existing quarantine or recovery route")
        txn = {"contract": CONTRACT, "state": "quarantine_intent", **selection, "quarantine": list(map(str, hidden)),
               "recover": reader, "descriptor_paths": list(map(str, addresses)),
               "reclaimed_C_allocated_bytes": 0, "D_objects_deleted": 0, "E_originals_deleted": 0}
        atomic_write_json(finished, txn, durable=True)

        with ExitStack() as parents:
            fds = []
            for path in ALIASES:
                fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                parents.callback(os.close, fd)
                fds.append(fd)
            try:
                for path, candidate, fd in zip(ALIASES, hidden, fds):
                    atomic_write_json(path.with_name(path.name+".cold-restore.json"),
                                      {"contract": CONTRACT, "selection": selection, "original": str(path),
                                       "restore_only_signal_prefix": True, "complete_ledger_restore": False}, durable=True)
                    os.rename(path.name, candidate.name, src_dir_fd=fd, dst_dir_fd=fd)
                    os.fsync(fd)
                if (any(os.path.lexists(path) for path in ALIASES) or _dashboard_signature() != baseline
                        or _committed_signal_readset(live, base) != signal_readset
                        or _service_snapshot() != quiet or committed_financial_fence(live.parent) != financial):
                    raise OSError("formal paper/dashboard output changed during quarantine")
                offline_candidate.require_reader(store, cold.DATASET, reader)
                if _D_objects(store, fixed, verify=False) != objects:
                    raise OSError("physical D object identity changed during quarantine")
                _guard_references(hidden, gen)
                if validate_aliases(hidden, live, gen=gen[:4])[1] != allocated:
                    raise OSError("quarantine allocation or identity changed")
            except Exception:
                for path, candidate, fd in zip(ALIASES, hidden, fds):
                    if candidate.exists() and not os.path.lexists(path):
                        os.rename(candidate.name, path.name, src_dir_fd=fd, dst_dir_fd=fd)
                        os.fsync(fd)
                txn["state"] = "retirement_aborted_restored_names"
                atomic_write_json(finished, txn, durable=True)
                raise
            before, windows_before = _available(live), windows_c_available_bytes()
            for index, (candidate, fd) in enumerate(zip(hidden, fds)):
                validate_aliases((candidate,), live, count=len(hidden)-index, gen=gen[:4])
                if process_references_many((candidate,), inode_keys={gen[:2]}):
                    raise BlockingIOError("a reader opened the quarantine before unlink; retain remaining names")
                txn.update(state="unlink_intent", next_exact_name=str(candidate), aliases_already_unlinked=index)
                atomic_write_json(finished, txn, durable=True)
                os.unlink(candidate.name, dir_fd=fd)
                os.fsync(fd)
            if any(os.path.lexists(path) for path in (*ALIASES, *hidden)):
                raise OSError("retired signal name reappeared")
            windows_after = windows_c_available_bytes()
            txn.pop("next_exact_name", None)
            txn.update(state="retired_exact_duplicate_C_signal_inode", aliases_already_unlinked=len(hidden),
                       reclaimed_C_allocated_bytes=allocated, WSL_available_delta_bytes=_available(live)-before,
                       Windows_C_available_before_bytes=windows_before, Windows_C_available_after_bytes=windows_after,
                       Windows_VHDX_compacted=False, dashboard_parity=baseline, committed_signal_readset=signal_readset,
                       unchanged_service_pids=quiet,
                       unchanged_state_revision=financial["state_revision"], observed_at=now().isoformat())
            atomic_write_json(finished, txn, durable=True)
    return {**txn, "receipt": str(finished)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("work", "raw-log", "d-log"):
        parser.add_argument("--"+name, type=Path, required=True)
    parser.add_argument("--apply-plan", type=Path, help="apply only the exact preserved eligible receipt")
    args = parser.parse_args()
    proof = perform(args.work.resolve(strict=True), args.raw_log, args.d_log, apply_plan=args.apply_plan)
    print(json.dumps(proof, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
