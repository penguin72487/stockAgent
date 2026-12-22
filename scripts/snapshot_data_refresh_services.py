#!/usr/bin/env python3
"""Publish a sanitized systemd snapshot for the hardened public dashboard."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import UTC, datetime
import fcntl
import hashlib
import json
import os
import sqlite3
import stat
from pathlib import Path
import sys
import time
import uuid


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

_SHARED_IMPORT_STARTED = time.perf_counter()

from stockagent import private_json  # noqa: E402
from stockagent.live.data_monitor_dashboard import (  # noqa: E402
    _refresh_service_states,
    build_data_monitor_feature_inventory,
    build_data_monitor_public_status,
    feature_source_metadata_sha256,
    project_data_monitor_summary,
)
from stockagent.live.dashboard_updates import metadata_signature  # noqa: E402
from stockagent.live.data_monitor_inventory import (  # noqa: E402
    InventorySnapshot,
    SourceRevisionChanged,
    build_feature_inventory,
    build_record_inventory,
    require_coherent_feature_source,
)
from stockagent.live.data_monitor_feature_shards import FeatureProjectionUnavailable  # noqa: E402
from stockagent.live.data_monitor_feature_receipt import (  # noqa: E402
    FEATURE_SOURCE_PAGES_MAX_BYTES,
    feature_observation_binding as _feature_observation_binding,
    feature_preview_checksum as _feature_preview_checksum,
    feature_revision_binding as _feature_revision_binding,
    feature_reuse_checksum as _feature_reuse_checksum,
    feature_reuse_receipt_path as _feature_reuse_receipt_path,
    feature_source_pages_path as _feature_source_pages_path,
    feature_source_signature as _feature_source_signature,
)
from stockagent.live.data_monitor_feature_pages import (  # noqa: E402
    feature_page_projections,
    valid_feature_page_preview,
    valid_feature_source_pages,
)
from stockagent.live.shioaji_api_dashboard import build_shioaji_public_status  # noqa: E402
from stockagent.live.tick_inventory import build_tick_inventory  # noqa: E402
from stockagent.live.bar_inventory import build_bar_inventory  # noqa: E402

_SHARED_IMPORT_OBSERVATION = {
    "schema_version": 1,
    "wall_ms": round((time.perf_counter() - _SHARED_IMPORT_STARTED) * 1_000, 3),
    "scope": "shared_module_imports_only_excludes_interpreter_and_stdlib_startup",
    "worker_modules_loaded_at_import_completion": {
        name: name in sys.modules for name in (
            "scripts.download_finlab_history",
            "downloader.download_finmind_complement",
            "downloader.download_finmind_sponsor",
        )
    },
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/live/data_monitor/refresh_services.json"),
    )
    parser.add_argument(
        "--public-status-output",
        type=Path,
        default=Path("artifacts/live/data_monitor/public_status.json"),
    )
    parser.add_argument(
        "--feature-inventory-output",
        type=Path,
        default=Path("artifacts/live/data_monitor/feature_inventory.json"),
    )
    parser.add_argument("--tick-audit-seconds", type=float, default=2.,
                        help="Bound cold Tick metadata audit per snapshot (0 < seconds <= 30).")
    parser.add_argument("--tick-audit-only", action="store_true",
                        help="Advance only the shared Tick metadata cache; the normal snapshot owner publishes it.")
    parser.add_argument("--bar-audit-seconds", type=float, default=2.,
                        help="Bound incremental observation-date projection work (0 < seconds <= 30).")
    parser.add_argument("--bar-audit-only", action="store_true",
                        help="Advance only minute/day metadata; normal snapshot publication remains the owner.")
    return parser.parse_args()


def _atomic_json(
    path: Path, payload: dict[str, object], *, compact: bool = False,
    strict_json: bool = False, sort_keys: bool = True,
    max_bytes: int | None = None, private_compact: bool = False,
) -> None:
    if private_compact and (not compact or strict_json or not sort_keys or max_bytes is not None):
        raise ValueError("private compact encoding requires the legacy compact cache contract")
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        if private_compact:
            temporary.write_bytes(private_json.compact_sorted_bytes(payload) + b"\n")
        else:
            encoded = (
                json.dumps(
                    payload, ensure_ascii=False, indent=None if compact else 2,
                    separators=(",", ":") if compact else None,
                    sort_keys=sort_keys, allow_nan=not strict_json,
                ) + "\n"
            )
            if max_bytes is not None and len(encoded.encode("utf-8")) > max_bytes:
                raise ValueError("atomic JSON exceeds bounded projection size")
            temporary.write_text(encoded, encoding="utf-8")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


# This producer owns a small private projection. Never forward free text,
# filenames, links, service commands, errors or unrecognised producer fields.
_WORK_FILE = Path("artifacts/operations/architecture-migration-20261212/one-cut/migration-progress.json")
_JOB_IDS = frozenset("routed cold frame reclaim finmind inventory reader partition drive tw "
                     "finmind_reclaim e_reclaim cutover adopt migration export_dedup regenerated pack_review head_review".split())
_WAIT_REASONS = frozenset("capacity reader source worker authorization verification schedule idle "
                          "changed publication dependency transfer evidence private".split())
_JOB_STATES = frozenset("running verifying waiting blocked completed".split())
_JOB_UNITS = frozenset("tables batches files bytes rows objects datasets".split())
_HANDOFF_UNITS = {"cutover": "files", "reclaim": "files", "e_reclaim": "bytes", "export_dedup": "files",
                  "finmind_reclaim": "files", "regenerated": "files", "pack_review": "objects", "head_review": "objects"}
_HANDOFF_STATES = {
    "running": {"running", "verifying"},
    "armed": {"waiting"},
    "blocked": {"blocked"},
    "manual": {"waiting", "blocked"},
}
_HANDOFF_REASONS = frozenset("locks owner backup pins implementation identity approval scan".split())
_REVIEW_JOBS = frozenset(("pack_review", "head_review"))
_REVIEW_REASONS = frozenset(("replace", "newpack", "delta", "adopted"))
_REVIEW_FIELDS = ("candidate_objects", "candidate_bytes", "released_objects", "released_bytes",
                  "verified_objects", "verify_total")


_SCHEDULES_ON_OVERVIEW = frozenset("shioaji_storage cold_metadata_observation lakehouse "
    "public_cold_publish source_local_repack_queue workspace_source_handoff v3_reader_activation "
    "storage_pressure source_repack_retirement packed_transport".split())


_AUTOMATION_ROOT = Path("/var/lib/stockagent")
_TICK_DATASET = "local-tw-index-derivatives-ticks"


def _automation_read(path: Path, limit: int, *, raw=False):
    """Bounded local receipt read. Only derived, allowlisted fields leave this module."""
    if path.resolve(strict=True) != path:
        raise ValueError("redirected receipt")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        st = os.fstat(stream.fileno())
        if (not stat.S_ISREG(st.st_mode) or st.st_size > limit or st.st_uid != os.geteuid()
                or st.st_mode & 0o022):
            raise ValueError("untrusted receipt")
        body = stream.read(limit + 1)
        if (len(body) != st.st_size or metadata_signature(os.fstat(stream.fileno())) != metadata_signature(st)
                or metadata_signature(path.lstat()) != metadata_signature(st)):
            raise ValueError("unstable receipt")
    if raw:
        return body

    def unique(entries):
        result = dict(entries)
        if len(result) != len(entries):
            raise ValueError("duplicate fields")
        return result
    return json.loads(body, object_pairs_hook=unique)


def _automation_count(value):
    if type(value) is not int or not 0 <= value < 2**53:
        raise ValueError("invalid count")
    return value


def _automation_time(value, now):
    stamp = (datetime.fromtimestamp(value, UTC) if type(value) in (int, float)
             else datetime.fromisoformat(value))
    if stamp.tzinfo is None or (stamp - now).total_seconds() > 10:
        raise ValueError("invalid receipt clock")
    return stamp.astimezone(UTC)


_ACTIVITY_ROOT = REPO_ROOT / "artifacts/operations/architecture-migration-20261212/one-cut"
_ACTIVITY_ROUTE = Path("/root/.local/share/stockagent/architecture-migration-20261212/route584-0830")
_ACTIVITY_ERRORS = (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError, AttributeError)


def _activity_proof(name, digest, root=_ACTIVITY_ROOT):
    raw = _automation_read(root / name, 16384, raw=True)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("changed rollout")
    return json.loads(raw)


_SQL_TURN = _ACTIVITY_ROOT / "single-ops-0830/sqlite-roll"
_SQL_WORKER = "632d241eb4c01b31df3b52745f0e47d56235e311f7854cb9c4ead3948b6c5c46"


def _sql_turn(now, directory=_SQL_TURN):
    try:
        change = _automation_read(directory / "accepted.json", 32768)
    except FileNotFoundError:
        try:
            state = _automation_read(directory / "queue.json", 4096)
        except FileNotFoundError:
            return None, None
        if (state["contract"] != "stockagent.sqlite_turn.v1" or state["worker"] != _SQL_WORKER
                or state["stage"] not in ("checkpoint", "queued", "installing", "blocked")):
            return "unconfirmed", None
        age = (now - _automation_time(state["at"], now)).total_seconds()
        return (state["stage"] if age <= 180 or state["stage"] == "blocked" else "unconfirmed"), None
    if (change["worker"] != _SQL_WORKER or change["old_pid"] != 340183 or change["chain"] is not True
            or change["timer_preserved"] is not True or change["reissued"] != 0
            or not change["new_pid"].isdecimal() or int(change["new_pid"]) <= 1 or change["new_pid"] == "340183"):
        raise ValueError("invalid SQLite handover")
    if _automation_read(directory / "worker-after.json", 32768)["code_identity_sha256"] != _SQL_WORKER:
        raise ValueError("unconfirmed worker")
    if _automation_read(directory / "reader-after.json", 2 * 1024**2)["reader_code_sha256"] != change["reader"]:
        raise ValueError("unconfirmed readers")
    return None, change


def _pair_deltas(now, parent=_ACTIVITY_ROOT / "single-diff-1141"):
    """Report only closed WSL frames, never count them as retired bytes."""
    approval = "16720beb8ef6bba9be6407116d3bb69b322c9ab2f20614441ccb6b4feac56c23"
    plan = _activity_proof("approved.json", approval, root=parent)
    ready = []
    for oid, count in ((744,4), (594,602)):
        try:
            row = _automation_read(parent / "data" / f"delta-{oid}.json", 8192)
        except FileNotFoundError:
            continue
        info = row["changed"]
        if (row["contract"] != "penguin.selected.delta.1141.v1" or row["basis"] != plan["basis"][str(oid)]
                or row["program"] != "85113e0d8e44f6838e860bc91b4760f3b6a621f8640e4910a5c1f7185a1d2c7c" or row["approval"] != approval
                or info["object"] != row["basis"]["origin"] or info["oid"] != oid or info["stored"] != f"delta-{oid}.zst"
                or _automation_count(row["roundtrip"]) != count or info["changed"] != count
                or not 0 < _automation_count(info["bytes"]) or row["installed"] is not False
                or row["released_bytes"] != 0 or not plan["at"] <= row["at"] <= now.timestamp()+5):
            raise ValueError("unconfirmed delta receipt")
        st = (parent / "data" / info["stored"]).lstat()
        if (not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or info["bytes"] != st.st_size
                or [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns] != row["identity"]):
            raise ValueError("frame changed")
        ready.append((count,row["at"],info["bytes"]))
    if ready:
        return dict(verified=sum(x[0] for x in ready), stored=sum(x[2] for x in ready),
                    observed=datetime.fromtimestamp(max(x[1] for x in ready),UTC).isoformat())


def _join_live(pid, ticks, unit, proc=Path("/proc")):
    try:
        p = proc / str(_automation_count(pid))
        row = (p / "stat").read_bytes().rsplit(b") ", 1)[-1].split()
        return (pid > 1 and len(row) >= 20 and row[0] not in (b"X", b"Z")
                and int(row[19]) == _automation_count(ticks)
                and (p / "cgroup").read_text().strip() == "0::/system.slice/" + unit)
    except FileNotFoundError:
        return False


def _join_activity(now, *, root=_ACTIVITY_ROOT, route=_ACTIVITY_ROUTE.with_name("route17-1320")):
    """Observe a bounded set of signed stages. Never infer deletion or training adoption."""
    owner = root / "single-run-1547"
    source = root / "single-source-switch-1547"
    program = "6531561ed3b7ea91bca11cafa08533cb9c5b0e31138423222704b003df45872f"
    def optional(p):
        try:
            return _automation_read(p, 16384)
        except FileNotFoundError:
            return None
    def stage(kind, receipt=None, timestamp="at"):
        d = {"stage": kind}
        if receipt is not None and timestamp in receipt:
            d["observed"] = _automation_time(receipt[timestamp], now).isoformat()
        return d
    reg = optional(owner / "started.json")
    error = optional(owner / "blocked.json")
    live = False
    if reg is not None:
        if (reg["unit"] != "stockagent-join-1547.service" or reg["route"] != program
                or reg["watcher"] != "00ff4ba47edd53c244844c2b7da11b4e14e276376cc4700ac74952742dbc850f"
                or _automation_count(reg["windows_pid"]) <= 1):
            raise ValueError("unexpected enrollment")
        _automation_time(reg["at"], now)
        live = error is None and _join_live(reg["pid"], reg["ticks"], reg["unit"])
    state = (stage("blocked", error) if error is not None else stage("assigned", reg)
             if live else stage("unconfirmed", reg) if reg is not None else stage("unassigned"))
    source_state = state
    try:
        installed = optional(source / "installed.json")
        if installed is not None:
            intent = _activity_proof("intent.json", installed["intent"], root=source)
            if (intent["identity"]["source"] != "88ed4ce7852b997fc1d1c21c15d7af7120d102b9a045c0a20c4f651e61e0a244"
                    or intent["identity"]["tool"] != "5fd439b37de4a44703cad926b583a4682d0b44930a3d786d0f5f2e8e79bc5594"
                    or installed["after"] != intent["after"] or installed["after"] != {
                        "scripts/download_finlab_intraday.py": "546ffc0be89a861b400b886476e6fa61f881814c991f445cedfce93e91b94d2e",
                        "scripts/download_finlab_market_intraday.py": "0eb0193a662bd2afa882a88761fb4f70cff864c1eea05b42063f7082fb96e406"}
                    or installed["dispatched"] != 0 or installed["reloaded"] != 0
                    or installed["native_adoption"] is not False):
                raise ValueError("unknown source installation")
            _automation_time(installed["at"], now)
            source_state = None  # Closed installation, no assertion about subsequent downloader runs.
        elif optional(source / "intent.json") is not None:
            source_state = stage("installing" if live else "incomplete", reg)
    except _ACTIVITY_ERRORS:
        source_state = stage("unconfirmed")
    try:
        bad = optional(route / "failed.json")
        if bad is not None:
            return stage("intent" if bad.get("open_intent") else "issued" if bad.get("issued") else "preflight", bad), source_state
        if optional(route / "native-failed.json") is not None:
            return stage("native_failure"), source_state
        if error is not None:
            return state, source_state
        entry = optional(route / "enroll.json")
        if entry is None:
            return state, source_state
        if (reg is None or entry["program"] != program or entry["seq"] != 168 or entry["reissued"] is not False
                or entry["at"] < reg["at"] or entry["until"] <= now.timestamp()):
            return stage("unconfirmed", entry), source_state
        listener = optional(route / "listener.json")
        offer = optional(route / "offer.json")
        if listener is None:
            return stage("listener" if live and offer is None else "unconfirmed", entry), source_state
        proof = hashlib.sha256(_automation_read(route / "enroll.json", 16384, raw=True)).hexdigest()
        # The Windows watcher starts the actual listener as a child process.
        if (listener["approval"] != proof or _automation_count(listener["pid"]) <= 1
                or listener["armed"] < entry["at"]):
            raise ValueError("unbound listener")
        if offer is None:
            return stage("grants" if live else "unconfirmed", listener, "armed"), source_state
        if (offer["program"] != program or offer["staged"] != proof or offer["listener"] != listener["pid"]
                or offer["expected"] != 2 or offer["unit"] != "stockagent-route17-1320.service"
                or offer["until"] <= now.timestamp() or not _join_live(offer["pid"], offer["ticks"], offer["unit"])):
            return stage("unconfirmed"), source_state
        token = hashlib.sha256(_automation_read(route / "offer.json", 16384, raw=True)).hexdigest()
        step = stage("locking", offer, "stamp")
        # First missing stage ends the contiguous chain.
        for name, field, label in (("native-bound", "token", "detach"), ("detached", "ticket", "pins"),
                                  ("retired", "offer", "index"), ("switched", "ticket", "pair"),
                                  ("000-intent", "ticket", "consent"), ("native", "ticket", "closing")):
            row = optional(route / (name + ".json"))
            if row is None:
                break
            if row[field] != token:
                raise ValueError("mixed transactions")
            step = stage(label, row) if "at" in row else dict(step, stage=label)
        return step, source_state
    except _ACTIVITY_ERRORS:
        return stage("unconfirmed"), source_state


def _activity_route(directory=_ACTIVITY_ROUTE.with_name("route584-1141")):
    """Never infer reclaimed bytes from a backup or from file absence."""
    _activity_proof("single-ops-0830/active584.json", "4c54ac26905bbd8549a46783719006a4dfa9687582e6ed7ccd8f21de32090f3f")
    _activity_proof("single-ops-0830/backup584.json", "8691e4b2c422ac6f45f1dff7891982efac92f089f1fc8fe8682c4dee5a13b1a2")
    registration = _activity_proof("single-ops-1141/admitted.json", "07755e59c14af8ea39ab8d3781ec4c077516697f4e95c34daf82fff7bd9d0eee")
    if hashlib.sha256(_automation_read(directory/"enroll.json", 4096, raw=True)).hexdigest() != registration["approval"]:
        return "unconfirmed"
    required = dict(paired=1, objects=1, source_originals=0, originals=0, open_intents=0,
                    release=True, allocated=199684096)
    try:
        doc = _automation_read(directory / "closed.json", 32768)
        if all(type(doc.get(k)) is type(v) and doc[k] == v for k, v in required.items()):
            def sealed(name):
                raw = _automation_read(directory / (name + ".json"), 32768, raw=True)
                return json.loads(raw), hashlib.sha256(raw).hexdigest()
            offer, ticket = sealed("offer")
            pair, digest = sealed("native")
            index, proof = sealed("index")
            if (offer["staged"] == registration["approval"] and offer["program"] == registration["program"]
                    and doc["ticket"] == ticket == pair["ticket"] and pair["release"] == required["allocated"]
                    and doc["native"] == digest and doc["index"] == proof and index["active"] is True
                    and index["current_old_edges"] == 0 and index["prior15"] and index["prior24"]):
                return None
            return "unconfirmed"
        return "unconfirmed"
    except FileNotFoundError:
        pass
    process = Path("/proc") / str(_automation_count(registration["pid"]))
    line = (process / "stat").read_bytes().rsplit(b") ", 1)[-1].split()
    if (len(line) < 20 or line[0] in (b"X", b"Z") or int(line[19]) != registration["ticks"]
            or (process / "cgroup").read_text().strip() != "0::/system.slice/stockagent-route584-1141.service"):
        return "unconfirmed"
    for name, phase in (("failed", "unconfirmed"), ("native-failed", "unconfirmed"), ("native", "pair"),
                        ("000-intent", "intent"), ("switched", "switched"), ("offer", "offer")):
        try:
            item = _automation_read(directory / (name + ".json"), 32768)
            if not isinstance(item, dict) or not item:
                return "unconfirmed"
            if phase == "offer" and (item.get("scope") != "heads584" or item.get("expected") != 1
                                     or item.get("staged") != registration["approval"]):
                return "unconfirmed"
            if phase == "pair" and (item.get("count") != 1 or item.get("release") != 199684096):
                return "unconfirmed"
            return phase
        except FileNotFoundError:
            continue
    if datetime.now(UTC).timestamp() >= registration["expires"] or _automation_read(directory/"listener.json", 4096) != registration["listener"]:
        return "unconfirmed"
    return "journal"


def _openbb_turn(now, directory=_ACTIVITY_ROOT / "single-ops-1141/openbb-roll"):
    try:
        proof = _automation_read(directory / "accepted.json", 16384)
    except FileNotFoundError:
        try:
            state = _automation_read(directory / "queue.json", 4096)
        except FileNotFoundError:
            return None, None
        if state["contract"] != "stockagent.openbb_turn.v1" or state["worker"] != "baef67693be0b114bc4227d010b1fbd1fb022ddfbdc60cf8483532039dbfd880":
            return "unconfirmed", None
        if state["stage"] == "blocked":
            return "blocked", None
        if (now - _automation_time(state["at"], now)).total_seconds() > 180:
            return "unconfirmed", None
        return (state["stage"] if state["stage"] in ("checkpoint", "queued", "installing") else "unconfirmed"), None
    if (proof["old_pid"] != 1182266 or not proof["new_pid"].isdecimal() or int(proof["new_pid"]) <= 1
            or proof["new_pid"] == "1182266" or proof["chain"] is not True or proof["timer_preserved"] is not True
            or proof["reissued"] != 0 or proof["worker"] != "baef67693be0b114bc4227d010b1fbd1fb022ddfbdc60cf8483532039dbfd880"
            or proof["reader"] != "4010406cc5a19fcb80fd837b4ac4a958b9cb7746a72571c05c856a3fd375f746"
            or _automation_read(directory/"worker-after.json", 32768)["code_identity_sha256"] != proof["worker"]
            or _automation_read(directory/"reader-after.json", 32768)["reader_code_sha256"] != proof["reader"]):
        raise ValueError("invalid OpenBB handoff")
    return None, proof


def _activity_paused(catalog, path=Path("/etc/stockagent/crypto-archive.paused.json")):
    from stockagent.data_sync.sealed_install_evidence import archived_refresh_held

    policy = _automation_read(path, 16384)
    names = ("binance", "binance-public-archive", "okx")
    return (policy["contract"] == "penguin.crypto-archive.pause.v1" and policy["paused"] is True
            and isinstance(policy["datasets"], list)
            and all(k in policy["datasets"] and archived_refresh_held(k, catalog["datasets"][k]) for k in names))


def _owns_preparation(pid, lock, *, shared=False):
    """Read the known worker's lock in a ProcSubset=pid service. Never open the lock."""
    from stockagent.data_sync.kernel_locks import whole_file_locks

    meta = lock.lstat()
    if (not stat.S_ISREG(meta.st_mode) or meta.st_uid != os.geteuid() or meta.st_nlink != 1
            or meta.st_mode & 0o022 or lock.resolve(strict=True) != lock):
        return False
    process = Path("/proc") / str(pid)
    device = (os.major(meta.st_dev), os.minor(meta.st_dev))
    with os.scandir(process / "fd") as entries:
        for entry in entries:
            try:
                if not entry.name.isdecimal() or os.readlink(entry.path) != str(lock):
                    continue
                with (process / "fdinfo" / entry.name).open("rb") as fp:
                    info = fp.read(32769)
                if len(info) > 32768:
                    continue
                locks = chr(10).join(line[5:].strip() for line in info.decode("ascii").splitlines()
                                  if line.startswith("lock:"))
                if (("FLOCK", "READ" if shared else "WRITE", pid, False) in whole_file_locks(locks, device, meta.st_ino)
                        and os.path.samestat(meta, os.stat(entry.path)) and os.path.samestat(meta, lock.lstat())):
                    return True
            except FileNotFoundError:
                continue
    return False


def _openbb_preparation(catalog, operation, now, dataset="local-openbb"):
    """The single local callback releases the catalog activity slot, retaining owner.lock."""
    import re

    if dataset not in {"local-openbb", "finmind-free"}:
        raise ValueError("unknown preparation")
    runtime = catalog["runtime_owner"]
    pid = _automation_count(runtime["pid"])
    row = catalog["datasets"][dataset]
    callbacks = [key for key, item in catalog["datasets"].items()
                 if item.get("state") in {"preparing_local_sqlite", "preparing_local_controls"}
                 and item.get("owner_activity_id") == runtime["activity_id"]]
    attempt = row["attempt_id"]
    controls = row["state"] == "preparing_local_controls"
    if (not pid or not _automation_count(row["attempts"]) or (not controls and row["state"] != "preparing_local_sqlite")
            or not runtime["activity_id"] or callbacks != [dataset]
            or not re.fullmatch("[0-9a-f]{32}", attempt)
            or (runtime["active_dataset"], runtime["active_attempt_id"]) not in
            ((None, None), (dataset, attempt))):
        raise ValueError("ambiguous preparation")
    path = operation / "publication" / (dataset + ".json")
    before = path.lstat()
    receipt = _automation_read(path, 32768)
    observed = _automation_time(receipt["observed_at_utc"], now)
    if (receipt["dataset"] != dataset or receipt["attempt_id"] != attempt or receipt["acceptance"] is not False
            or observed < max(_automation_time(t["started_at_utc"], now) for t in (runtime, row))
            or (now - observed).total_seconds() > 300):
        raise ValueError("unverified preparation")
    work = dict(state="running", observed=observed.isoformat())
    if controls:
        if (receipt["stage"] != "freezing_mutable_controls" or receipt.get("files_total") is not None
                or _automation_count(receipt["controls_frozen"]) > _automation_count(receipt["files_examined"])):
            raise ValueError("invalid control preparation")
        work.update(attempt=row["attempts"], phase="controls", examined=receipt["files_examined"],
                    frozen=receipt["controls_frozen"], frozenBytes=_automation_count(receipt["control_bytes_frozen"]))
    elif (not re.fullmatch("[0-9a-f]{64}", receipt["sqlite_state_identity"])
          or not 0 < _automation_count(receipt["sqlite_state_index"]) <= _automation_count(receipt["sqlite_states_total"])):
        raise ValueError("invalid database preparation")
    elif dataset == "finmind-free":
        work.update(attempt=row["attempts"], database=receipt["sqlite_state_index"], databases=receipt["sqlite_states_total"])
    try:
        if not (_owns_preparation(pid, operation / "owner.lock")
                or (_owns_preparation(pid, operation / "owner.lock", shared=True)
                    and _owns_preparation(pid, operation / "progress-writer.lock"))):
            raise ValueError("preparation lock owner mismatch")
    except PermissionError as exc:
        # The public observer has no process inspection capabilities. Only a
        # denied procfs inspection can use this read-only heartbeat projection.
        proc = Path("/proc") / str(pid)
        denied = Path(exc.filename or "")
        auth = "0::/system.slice/stockagent-storage-lifecycle.service"
        if (exc.errno != 13 or (denied != proc / "fd" and denied.parent not in (proc / "fd", proc / "fdinfo"))
                or (proc / "cgroup").read_text().strip() != auth
                or before.st_nlink != 1 or abs(before.st_mtime - observed.timestamp()) > 3
                or not -3 <= (now - observed).total_seconds() <= 120):
            raise ValueError("no matching heartbeat") from exc
        fields = (proc / "stat").read_bytes().rsplit(b") ", 1)[-1].split()
        if len(fields) < 20 or fields[0] in (b"X", b"Z") or _automation_count(runtime["start_ticks"]) != int(fields[19]):
            raise ValueError("worker changed")
        work["evidence"] = "heartbeat"
    if metadata_signature(path.lstat()) != metadata_signature(before):
        raise ValueError("preparation changed")
    if controls:
        return work
    stage = receipt["stage"]
    if stage == "checking_sqlite_snapshot":
        return dict(work, phase="sqlite_check")
    if stage != "snapshotting_sqlite_state":
        raise ValueError("unknown preparation phase")
    work["phase"] = "sqlite_pages"
    done, total = receipt.get("phase_completed_items"), receipt.get("phase_total_items")
    if done is not None or total is not None:
        if not 0 < _automation_count(total) or _automation_count(done) > total:
            raise ValueError("invalid page counts")
        work.update(current=done, total=total, unit="pages")
    return work


_OPENBB_BLOCK = "a764207d08e33992c326f1d0eb910b3d0397346d30dba7fa3845ffcb9af729dc"
_MERGED_READER = "4010406cc5a19fcb80fd837b4ac4a958b9cb7746a72571c05c856a3fd375f746"


def _journal_supersedes(now, predecessor, directory, receipt, *, queued):
    """Prove the withdrawn OpenBB attempt is still unissued before coalescing."""
    if "absorbed_openbb" not in receipt:
        return False
    old = directory.parent.parent / "single-ops-1141/openbb-roll"
    stopped = _activity_proof("blocked.json", _OPENBB_BLOCK, root=old)
    if (receipt["absorbed_openbb"] != _OPENBB_BLOCK or stopped["intent"] is not False
            or stopped["accepted"] is not False or not predecessor or predecessor["worker"] != _SQL_WORKER
            or predecessor["new_pid"] != "1182266" or predecessor["old_pid"] != 340183
            or predecessor["reader"] != "dcc74139da597d56a466a443dcfa86fe5218b0742a1760e916f4c4ea65baa5f8"
            or predecessor["chain"] is not True or predecessor["timer_preserved"] is not True
            or predecessor["reissued"] != 0 or receipt["at"] < stopped["at"]):
        raise ValueError("unverified combined OpenBB handover")
    _automation_time(receipt["at"], now)
    for path in (old / "intent.json", old / "accepted.json", directory / "blocked.json"):
        try:
            path.lstat()
        except FileNotFoundError:
            continue
        raise ValueError("conflicting handover evidence")
    if queued:
        registration = _automation_read(directory / "registered.json", 4096)
        pid = _automation_count(registration["pid"])
        process = Path("/proc") / str(pid)
        state = (process / "stat").read_bytes().rsplit(b") ", 1)[-1].split()
        if (pid <= 1 or len(state) < 20 or state[0] in (b"X", b"Z")
                or int(state[19]) != _automation_count(registration["ticks"])
                or registration["target"] != receipt["worker"] or registration["dispatch"] != 0
                or not stopped["at"] <= registration["at"] <= receipt["at"]
                or registration["expires"] <= now.timestamp()
                or registration["previous"] != "8c42bc0309d8ca0044be904fe292ece9dce7186f8843b3d56bc9b1a0ab1dfef8"
                or (process / "cgroup").read_text().strip() != "0::/system.slice/stockagent-journal-1320.service"):
            raise ValueError("unconfirmed combined handover owner")
    return True


def _journal_handoff(now, predecessor, directory=_ACTIVITY_ROOT / "single-ops-1320/journal-roll", *, activity=None):
    """Admit the original OpenBB chain or the exact signed, unissued predecessor."""
    worker = "e8883cdcda30f3b6ffdd2df1c02d8792991bad1ff69acca794b65a96a3df65a4"
    try:
        applied = _automation_read(directory / "accepted.json", 16384)
    except FileNotFoundError:
        try:
            event = _automation_read(directory / "queue.json", 4096)
        except FileNotFoundError:
            return None, None
        if (event["contract"] != "stockagent.journal_turn.v1" or event["worker"] != worker
                or event["stage"] not in {"predecessor", "checkpoint", "queued", "installing", "blocked"}):
            raise ValueError("unknown handoff")
        if event["stage"] != "blocked" and (now - _automation_time(event["at"], now)).total_seconds() > 210:
            return "unconfirmed", None
        if (event["stage"] in {"checkpoint", "queued", "installing"}
                and _journal_supersedes(now, predecessor, directory, event, queued=True)
                and activity is not None and activity.get("openbb_turn") == "blocked"):
            activity.pop("openbb_turn")
        return event["stage"], None
    combined = _journal_supersedes(now, predecessor, directory, applied, queued=False)
    expected_worker = _SQL_WORKER if combined else "baef67693be0b114bc4227d010b1fbd1fb022ddfbdc60cf8483532039dbfd880"
    if (not predecessor or predecessor["worker"] != expected_worker
            or str(applied["old_pid"]) != predecessor["new_pid"] or applied["new_pid"] == predecessor["new_pid"]
            or not applied["new_pid"].isdecimal() or int(applied["new_pid"]) <= 1
            or applied["chain"] is not True or applied["timer_preserved"] is not True or applied["reissued"] != 0
            or applied["worker"] != worker or applied["reader"] != (_MERGED_READER if combined else predecessor["reader"])
            or _automation_read(directory / "worker-after.json", 32768)["code_identity_sha256"] != worker
            or _automation_read(directory / "reader-after.json", 2 * 1024**2)["reader_code_sha256"] != applied["reader"]):
        raise ValueError("invalid handoff from OpenBB")
    if combined and activity is not None and activity.get("openbb_turn") == "blocked":
        activity.pop("openbb_turn")
    return None, applied


def _stream_handoff(previous, directory=_ACTIVITY_ROOT / "single-ops-1935/roll"):
    """Only replace the original worker PID after a signed reader and service transition."""
    try:
        item = _automation_read(directory / "accepted.json", 16384)
    except FileNotFoundError:
        return previous
    if (not previous or previous["worker"] != "e8883cdcda30f3b6ffdd2df1c02d8792991bad1ff69acca794b65a96a3df65a4"
            or previous["reader"] != _MERGED_READER or previous["new_pid"] != str(item["old_pid"])
            or item["new_pid"] == previous["new_pid"] or not item["new_pid"].isdecimal()
            or int(item["new_pid"]) <= 1 or item["chain"] is not True or item["timer_preserved"] is not True
            or item["reissued"] != 0 or item["worker"] != "49a3b44c6df2672e57cbfed3f93f62ee28922e2d3b1272dbe60bce0c6994d8ca"
            or item["reader"] != "711b317571fb440065a364af7cc3ab47224c2a2efcccff9bb9e69387fbf32a10"
            or _automation_read(directory / "worker-after.json", 32768)["code_identity_sha256"] != item["worker"]
            or _automation_read(directory / "reader-after.json", 2 * 1024**2)["reader_code_sha256"] != item["reader"]):
        raise ValueError("unconfirmed streaming handover")
    return item


def _union_handoff(previous, directory=_ACTIVITY_ROOT / "single-ops-2219/roll"):
    """Only replace the original worker PID after a signed reader and service transition."""
    try:
        item = _automation_read(directory / "accepted.json", 16384)
    except FileNotFoundError:
        return previous
    if (not previous or previous["worker"] != "49a3b44c6df2672e57cbfed3f93f62ee28922e2d3b1272dbe60bce0c6994d8ca"
            or previous["reader"] != "711b317571fb440065a364af7cc3ab47224c2a2efcccff9bb9e69387fbf32a10" or previous["new_pid"] != str(item["old_pid"])
            or item["new_pid"] == previous["new_pid"] or not item["new_pid"].isdecimal()
            or int(item["new_pid"]) <= 1 or item["chain"] is not True or item["timer_preserved"] is not True
            or type(item["reissued"]) is not int or item["reissued"] != 0 or item["worker"] != "7f68f3e5859c5baf1fc0f84f447fa7f54c39638e0d5c4b8125d9e17abf4ee955"
            or item["reader"] != "bf66c262bb78fb957751110768760d486512a6fb83175eb8b8221b3164b24c44"
            or _automation_read(directory / "worker-after.json", 32768)["code_identity_sha256"] != item["worker"]
            or _automation_read(directory / "reader-after.json", 2 * 1024**2)["reader_code_sha256"] != item["reader"]):
        raise ValueError("unconfirmed union handover")
    return item


def _admission_handoff(previous, directory=_ACTIVITY_ROOT / "single-ops-2219/intake-roll"):
    return _validated_worker_transition(previous, directory,
        "7f68f3e5859c5baf1fc0f84f447fa7f54c39638e0d5c4b8125d9e17abf4ee955",
        "12ff1db066ca832a8a2bdced5136d1a6cf610c1d753bd9a9fbdbb5ff321f3ae5")


def _frontier_handoff(previous, directory=_ACTIVITY_ROOT / "single-ops-0520/roll"):
    return _validated_worker_transition(previous, directory,
        "12ff1db066ca832a8a2bdced5136d1a6cf610c1d753bd9a9fbdbb5ff321f3ae5",
        "fbaa711a41731edcb2f870602f1c2ddf769c38e417b113a4d1a26e90399d2802")


def _route_handoff(previous, directory=_ACTIVITY_ROOT / "single-ops-0520/route-roll"):
    return _validated_worker_transition(previous, directory,
        "fbaa711a41731edcb2f870602f1c2ddf769c38e417b113a4d1a26e90399d2802",
        "fe1f6e5fe2d53c08def99ba45c710356784ee50afc2e004b343cd2252ea220fd",
        new_reader="a685d978b4a38c4fe04b057ca51f28355d1acfb4a97e4ce1987b56118f0a7947")


def _validated_worker_transition(previous, directory, before, worker, *, new_reader=None):
    """Require receipts for both the original reader and the new worker binding."""
    try:
        item = _automation_read(directory / "accepted.json", 16384)
    except FileNotFoundError:
        return previous
    prior_reader = "bf66c262bb78fb957751110768760d486512a6fb83175eb8b8221b3164b24c44"
    reader = new_reader or prior_reader
    observed = _automation_read(directory / "reader-after.json", 2 * 1024**2)
    if (not previous or previous["worker"] != before
            or previous["reader"] != prior_reader or previous["new_pid"] != str(item["old_pid"])
            or item["new_pid"] == previous["new_pid"] or not item["new_pid"].isdecimal()
            or int(item["new_pid"]) <= 1 or item["chain"] is not True or item["timer_preserved"] is not True
            or type(item["reissued"]) is not int or item["reissued"] != 0 or item["worker"] != worker
            or item["reader"] != reader or observed["reader_code_sha256"] != reader
            or observed["loaded_worker_code_identity"] != worker
            or _automation_read(directory / "worker-after.json", 32768)["code_identity_sha256"] != worker):
        raise ValueError("unconfirmed storage worker handoff")
    return item


def _activity_rollout(catalog, service, now, publication):
    result = {}
    try:
        if _activity_paused(catalog):
            result["archive_pause"] = True
    except _ACTIVITY_ERRORS + (ImportError, RuntimeError):
        pass
    if catalog["datasets"].get("local-openbb", {}).get("state") == "preparing_local_sqlite":
        result["openbb"] = {"state": "unconfirmed"}
    approved = _activity_proof("single-ops-0830/accepted.json", "83cac1c7f88059aa15ba50795178131c5aca11b4dea77b952ba8d3d71f4f8bf1")
    try:
        stage, fresh = _sql_turn(now)
        if stage:
            result["sql_turn"] = stage
        if fresh:
            approved = fresh
    except _ACTIVITY_ERRORS:
        result["sql_turn"] = "unconfirmed"
    try:
        phase, successor = _openbb_turn(now)
        if phase:
            result["openbb_turn"] = phase
        if successor:
            approved = successor
    except _ACTIVITY_ERRORS:
        result["openbb_turn"] = "unconfirmed"
    try:
        stage, journal = _journal_handoff(now, approved, activity=result)
        if stage:
            result["journal_turn"] = stage
        if journal:
            approved = _route_handoff(_frontier_handoff(_admission_handoff(_union_handoff(_stream_handoff(journal)))))
    except _ACTIVITY_ERRORS:
        result["journal_turn"] = "unconfirmed"
    runtime = catalog["runtime_owner"]
    pid = _automation_count(runtime["pid"])
    if (service.get("ActiveState") != "active" or service.get("SubState") != "running"
            or approved["new_pid"] != str(pid) or service.get("MainPID") != str(pid)):
        return result
    process = (Path("/proc") / str(pid) / "stat").read_bytes().rsplit(b") ", 1)[-1].split()
    if len(process) < 20 or process[0] in (b"X", b"Z") or runtime["start_ticks"] != int(process[19]):
        return result
    for dataset, key in (("yahoo-market", "yahoo"), ("local-openbb", "openbb"), ("finmind-free", "finmind")):
        try:
            row = catalog["datasets"].get(dataset)
            if not row or (key == "finmind" and row["state"] not in {"processing", "preparing_local_sqlite", "preparing_local_controls"}):
                continue
            if row["state"] in {"migration_committed", "verified", "completed"}:
                continue
            if key == "yahoo":
                _activity_proof("single-yahoo-0830/ready.json", "4daa96e54f2ea4c5e47f25423e0f3d6c8b0edeccf30089120e4dd627d623863d")
            if row["state"] == "processing" or (key in {"openbb", "finmind"} and row["state"] in {"preparing_local_sqlite", "preparing_local_controls"}):
                work = publication(dataset)
                if work and work.get("observed"):
                    result[key] = work
            elif row["state"] in {"waiting_retry", "waiting_source_owner", "pending"}:
                reason = "queued"
                if row["state"] == "waiting_source_owner":
                    reason = "owner"
                elif row["state"] == "waiting_retry":
                    hint = row.get("E_capacity_wait", {}).get("observed_at_utc")
                    if hint and _automation_time(hint, now).timestamp() > approved["at"]:
                        reason = "capacity"
                    elif _automation_time(row["started_at_utc"], now).timestamp() > approved["at"]:
                        reason = "retry"
                if key == "openbb" and row.get("error_type") == "IncompleteIncrementalWorkspace" and row["state"] == "waiting_retry":
                    reason = "consumed"
                result[key] = {"state": reason}
        except _ACTIVITY_ERRORS:
            result[key] = {"state": "unconfirmed"}
    return result


def _automation_ticks(base, service, now, *, activity=None):
    """Never join an old worker's progress to a new attempt or infer a committed head."""
    import re

    root = base / "lakehouse-control/dataset-versions"
    head = root / "current.json"
    selected = metadata_signature(head.lstat())
    current = _automation_read(head, 16384)
    operation = Path(current["operation_directory"])
    if (operation.parent != root / "operations" or not re.fullmatch("[a-f0-9]{16}-[a-f0-9]{32}", operation.name)
            or current["contract"] != "all_catalog_incremental_migration_v1"
            or not re.fullmatch("[a-f0-9]{64}", current["plan_sha256"])
            or operation.name[:16] != current["plan_sha256"][:16]):
        raise ValueError("unknown catalog")
    progress = operation / "progress.json"
    owner_stamp = metadata_signature(progress.lstat())
    # This per-operation catalog includes the full history of attempts on all 68 sources.
    # Bound only this verified path, never relax the caps on heartbeat or public receipts.
    catalog = _automation_read(progress, 16 * 1024**2)
    if catalog["contract"] != current["contract"] or catalog["plan_sha256"] != current["plan_sha256"]:
        raise ValueError("catalog changed")
    def publication(dataset):
        if dataset in {"local-openbb", "finmind-free"} and catalog["datasets"][dataset]["state"] in {"preparing_local_sqlite", "preparing_local_controls"}:
            return _openbb_preparation(catalog, operation, now, dataset)
        return _source_progress(dataset, catalog, service, operation, now, head, selected, progress, owner_stamp)

    if activity is not None and base == _AUTOMATION_ROOT:
        try:
            facts = _activity_rollout(catalog, service, now, publication)
            if selected == metadata_signature(head.lstat()) and owner_stamp == metadata_signature(progress.lstat()):
                activity.update(facts)
        except _ACTIVITY_ERRORS:
            pass
    return publication(_TICK_DATASET)


def _source_progress(dataset, catalog, service, operation, now, head, selected, progress, owner_stamp):
    row = catalog["datasets"][dataset]
    attempt = _automation_count(row["attempts"])
    if row["state"] in {"verified", "migration_committed", "completed"}:
        return None
    if row["state"] != "processing":
        state = {"waiting_retry": "retry", "waiting_source_owner": "owner", "pending": "queued",
                 "recovery": "readback", "recovery_deferred_user_migration": "readback",
                 "migration_committed_scratch_retirement_pending": "scratch",
                 "verified_scratch_retirement_pending": "scratch"}.get(row["state"])
        if not state:
            raise ValueError("unknown catalog state")
        result = dict(attempt=attempt, state=state, owner=service.get("ActiveState") == "active")
        if state == "retry" and type(row.get("retry_at_unix")) in (float, int):
            due = datetime.fromtimestamp(row["retry_at_unix"], UTC)
            if due > now:
                result["retry_after"] = due.isoformat()
        return result
    runtime = catalog["runtime_owner"]
    pid = _automation_count(runtime["pid"])
    if (service.get("ActiveState") != "active" or service.get("SubState") != "running"
            or str(pid) != service.get("MainPID") or not pid or not attempt
            or runtime["active_dataset"] != dataset
            or not runtime["activity_id"] or runtime["activity_id"] != row["owner_activity_id"]
            or not row["attempt_id"] or row["attempt_id"] != runtime["active_attempt_id"]):
        raise ValueError("inactive source")
    receipt = _automation_read(operation / "publication" / (dataset + ".json"), 32768)
    process = (Path("/proc") / str(pid) / "stat").read_bytes().rsplit(b") ", 1)[-1].split()
    delta_observation = (
        dataset in {"local-openbb", "finmind-free"} and receipt.get("stage") == "publishing_sqlite_state"
        and set(receipt) == {"attempt_id", "completed_bytes", "dataset", "observed_at_utc", "sqlite_state_identity",
                             "sqlite_state_index", "sqlite_states_total", "sqlite_substage", "stage", "total_bytes"}
        and receipt["sqlite_substage"] in {"encoding", "checking_sqlite_encoded_objects",
                                          "reconstructing_sqlite_blocks", "waiting_D_publication_turn"}
        and len(receipt["sqlite_state_identity"]) == 64
        and set(receipt["sqlite_state_identity"]) <= set("0123456789abcdef")
        and 0 < _automation_count(receipt["sqlite_state_index"]) <= _automation_count(receipt["sqlite_states_total"])
    )
    if (len(process) < 20 or process[0] in (b"X", b"Z") or _automation_count(runtime["start_ticks"]) != int(process[19])
            or receipt["dataset"] != dataset or receipt["attempt_id"] != row["attempt_id"]
            or (not delta_observation and receipt.get("acceptance") is not False)):
        raise ValueError("mismatched publication")
    if selected != metadata_signature(head.lstat()) or owner_stamp != metadata_signature(progress.lstat()):
        raise ValueError("changed storage owner")
    observed = _automation_time(receipt["observed_at_utc"], now)
    if observed < _automation_time(runtime["started_at_utc"], now):
        raise ValueError("publication predates owner")
    stage = receipt["stage"]
    result = dict(attempt=attempt, observed=observed.isoformat(), state="running", phase="processing")
    if dataset != _TICK_DATASET and receipt.get("files_total"):
        result["sourceTotal"] = _automation_count(receipt["files_total"])
    if stage == "publishing_sqlite_state" and dataset in {"local-openbb", "finmind-free"}:
        substage = receipt.get("sqlite_substage")
        if substage in {"encoding", "checking_sqlite_encoded_objects", "reconstructing_sqlite_blocks"}:
            count, total = map(_automation_count, (receipt["completed_bytes"], receipt["total_bytes"]))
            if not 0 <= count <= total or not total:
                raise ValueError("inconsistent SQLite byte counters")
            result.update(phase="sqlite_encode" if substage == "encoding" else "sqlite_verify",
                          current=count, total=total, unit="bytes", step=substage,
                          database=_automation_count(receipt["sqlite_state_index"]))
        elif substage == "waiting_D_publication_turn":
            result.update(state="turn")
    elif stage in {"loading_previous_inventory", "validating_previous_inventory", "discovering_sqlite_states", "censusing_source"}:
        result["phase"] = {"loading_previous_inventory":"load", "validating_previous_inventory":"validate",
                           "discovering_sqlite_states":"discover", "censusing_source":"census"}[stage]
        if stage in {"discovering_sqlite_states", "censusing_source"}:
            examined = receipt.get("files_examined", receipt.get("files_completed"))
            if examined is not None:
                result["examined"] = _automation_count(examined)
    elif stage == "routing_and_hashing":
        count, total = map(_automation_count, (receipt["files_completed"], receipt["files_total"]))
        if not 0 <= count <= total or total == 0:
            raise ValueError("inconsistent file counters")
        result.update(phase="routing", current=count, total=total, unit="files")
    elif stage in {"packing_changed_small_files", "packing_changed_loose_files"}:
        result["phase"] = "packing"
        work = receipt.get("small_pack_work") if stage == "packing_changed_small_files" else None
        if work:
            count, total = map(_automation_count, (work["completed_items"], work["total_items"]))
            if not 0 <= count <= total or total == 0:
                raise ValueError("inconsistent pack counters")
            result.update(current=count, total=total, unit="items")
    elif stage in {"waiting_D_source_capacity", "waiting_D_publication_turn"}:
        result.update(state="capacity" if stage == "waiting_D_source_capacity" else "turn")
    elif stage == "installing_sealed_source_batch":
        result.update(phase="install")
    elif stage in {"verifying_complete_file_storage", "computing_portable_cohort_fingerprint",
                   "verifying_observation_cohort_stability"}:
        result["phase"] = {"verifying_complete_file_storage": "binding",
                           "computing_portable_cohort_fingerprint": "fingerprint",
                           "verifying_observation_cohort_stability": "stability"}[stage]
        if receipt.get("phase_total_items") is not None and receipt.get("phase_completed_items") is not None:
            count, total = map(_automation_count, (receipt["phase_completed_items"], receipt["phase_total_items"]))
            if not total or not 0 <= count <= total:
                raise ValueError("inconsistent sealed scope")
            result.update(current=count, total=total, unit="items")
        # Missing phase counters must never fall back to the previous stage's completed files.
        return result
    elif stage in {"verifying_source_stability", "source_fences_verified"}:
        result["phase"] = "verifying"
    elif stage in {"committing_complete_inventory", "counting_inventory_object_references"}:
        result["phase"] = "inventory"
    if (result["phase"] in {"verifying", "inventory", "packing", "load", "validate"} and "current" not in result
            and receipt.get("phase_total_items") and receipt.get("phase_completed_items") is not None):
        count, total = map(_automation_count, (receipt["phase_completed_items"], receipt["phase_total_items"]))
        if count > total:
            raise ValueError("inconsistent phase counters")
        result.update(current=count, total=total, unit="items")
    if dataset != _TICK_DATASET and result.get("sourceTotal") and "current" not in result:
        completed = _automation_count(receipt["files_completed"])
        if completed > result["sourceTotal"]:
            raise ValueError("inconsistent source counters")
        result.update(current=completed, total=result["sourceTotal"], unit="files")
    return result


def _automation_git(base, now):
    import re

    root = base / "daily-git"
    receipt = _automation_read(root / "latest.json", 512 * 1024)
    if (receipt["contract"] != "stockagent_daily_git_v2" or receipt["branch"] != "refs/heads/twRule"
            or receipt["apply"] is not True or receipt["organize"] is not True):
        raise ValueError("unexpected daily Git receipt")
    observed = _automation_time(receipt["finished_at"], now)
    state = receipt["state"]
    if state not in {"pushed", "up_to_date", "deferred", "failed", "review_pending"}:
        raise ValueError("unknown outcome")
    result = dict(observed=observed.isoformat(), status=state)
    if state == "deferred" and receipt.get("reason") == "candidate_tests_failed":
        result["status"] = "tests_failed"
        check = receipt.get("checks", {}).get("pytest", {})
        log = Path(check.get("log", ""))
        if (check.get("exit_code") == 2 and log.name == "pytest.log" and log.parent.parent == root
                and re.fullmatch("checks-[a-zA-Z0-9_-]{1,64}", log.parent.name)):
            # Never forward raw log lines, paths, branch names or ref IDs.
            try:
                text = _automation_read(log, 128 * 1024, raw=True)
            except (OSError, ValueError):
                return result
            match = re.search(rb"Interrupted: (\d{1,5}) errors? during collection", text)
            if match and b"ModuleNotFoundError: No module named 'tools'" in text:
                result.update(status="missing_tools", errors=int(match[1]))
    return result


def _automation_drive(base, now):
    receipt = _automation_read(base / "drive-migration/daily-index/status.json", 65536)
    if receipt["contract"] != "stockagent.drive_daily_index.v1.status":
        raise ValueError("unexpected index")
    observed = _automation_time(receipt["observed_at_epoch"], now)
    pending = _automation_count(receipt["pending"]) + _automation_count(receipt["pending_history"])
    failures = _automation_count(receipt["evidence_failures"])
    status = ("attention" if failures else "pending" if pending else
              "caught_up" if receipt["stage"] == "caught_up" else "unknown")
    result = dict(observed=observed.isoformat(), status=status, pending=pending)
    if type(receipt.get("next_check_at_epoch")) in (int, float):
        due = datetime.fromtimestamp(receipt["next_check_at_epoch"], UTC)
        if 0 < (due - observed).total_seconds() <= 86400:
            result["check_due"] = due.isoformat()
    return result


_COLD_RECEIPT = (REPO_ROOT / "artifacts/operations/architecture-migration-20261212/one-cut"
                 / "single-cold-0134/progress/status.json")
_COLD_UNIT = "stockagent-cold-delta-0134.service"


def _automation_cold(path, unit, now):
    """This single campaign verifies versions only. It never claims space released."""
    import re

    active = unit.get("ActiveState") in {"active", "activating"} and unit.get("SubState") in {"running", "start"}
    try:
        receipt = _automation_read(path, 8192)
    except FileNotFoundError:
        return {"unavailable": True} if active else None
    observed = _automation_time(receipt["observed_at"], now)
    counters = {key: _automation_count(receipt[key])
                for key in ("groups_done", "groups_total", "done", "total", "reused", "read_bytes", "verified_rows")}
    state = receipt["state"]
    if (state not in {"running", "complete", "blocked"} or _automation_count(receipt["released_bytes"])
            or not 0 < counters["total"] or not 0 < counters["groups_total"]
            or counters["done"] > counters["total"] or counters["groups_done"] > counters["groups_total"]):
        raise ValueError("invalid verification receipt")
    if state == "complete":
        if counters["done"] != counters["total"] or counters["groups_done"] != counters["groups_total"]:
            raise ValueError("incomplete verification receipt")
        return None
    result = dict(counters, observed=observed.isoformat(), state=state)
    if state == "running" and not active:
        result["state"] = "unconfirmed"
    elif state == "running" and receipt.get("eta_seconds") is not None:
        result["eta_seconds"] = _automation_count(receipt["eta_seconds"])
    if state == "blocked" and receipt.get("reason") in {
            "worker_failed", "invalid_progress", "stopped", "changed_input", "timed_out"}:
        result["reason"] = receipt["reason"]
    batch = receipt.get("current_batch")
    if isinstance(batch, str) and re.fullmatch(r"(?:binance|okx)-[0-9]{1,3}", batch):
        result["batch"] = batch
    return result


_EVIDENCE_MANIFESTS = (
    ("taifex_public", "taifex-public-history"),
    ("training_recipes", "training-dataset-recipes"),
    ("tw_minute_source", "tw-minute-source-cold"),
    ("tw_minute_training", "tw-minute-train"),
    ("tw_public", "tw-public"),
)
_EVIDENCE_INDEX = Path("/root/.local/share/stockagent/architecture-migration-20261212"
                       "/positive-references-143/positive.sqlite")
_EVIDENCE_HOURLY = REPO_ROOT / ("artifacts/operations/architecture-migration-20261212/"
                                "one-cut/dot-inventory-gap-164/schedule-state.json")
_EVIDENCE_STATUS = REPO_ROOT / ("artifacts/operations/architecture-migration-20261212/"
                                "one-cut/single-ops-143/status.json")
_EVIDENCE_US = REPO_ROOT / "artifacts/data_repair/shioaji_us_history/scheduler.json"


def _evidence_next(value, now):
    if not isinstance(value, str):
        return None
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is not None and 0 < (stamp - now).total_seconds() < 86400 * 2:
        return stamp.astimezone(UTC).isoformat()
    return None


def _evidence_observations(db, now, status):
    """Accept an unchanged revision's newer check only from its matching signed-off feed."""
    checkpoints = db.execute(
        "SELECT feed, observed_ns, token, descriptor_count, missing FROM checkpoints "
        "WHERE feed IN ('committed','head')").fetchall()
    stamps = {feed: _automation_time(epoch / 1e9, now) for feed, epoch, *_ in checkpoints}
    # A checkpoint is written only when its token changes. A normal no-change
    # observation advances the per-feed clock in the producer's small report.
    errors = (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError, AttributeError)
    try:
        report = _automation_read(status, 16384)
        if (report["contract"] != "stockagent.references.143" or report["failures"] != {}
                or report["production_cutover"] is not False or report["retirement_authority"] is not False
                or type(report["observed_ns"]) is not int):
            return stamps
        _automation_time(report["observed_ns"] / 1e9, now)
    except errors:
        return stamps
    for feed, epoch, token, scopes, missing in checkpoints:
        try:
            row = report["feeds"][feed]
            stamp = row["observed_ns"]
            if (row["feed"] == feed and type(token) is bytes and len(token) == 32
                    and row["token"] == token.hex() and row["retirement_authority"] is False
                    and _automation_count(row["scopes"]) == scopes
                    and _automation_count(row["missing"]) == missing
                    and _automation_count(row["payload_bytes_read"]) == 0
                    and type(stamp) is int and epoch < stamp <= report["observed_ns"]):
                stamps[feed] = _automation_time(stamp / 1e9, now)
        except errors:
            continue
    return stamps


def _evidence_index(path, now, *, commits=None, status=_EVIDENCE_STATUS):
    """Bounded control-only lookups. Never scan or open archive payloads."""
    path = Path(path)
    def clear():
        return not any(Path(str(path) + s).exists() for s in ("-journal", "-wal", "-shm"))
    before = path.lstat()
    if (path.resolve(strict=True) != path or not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
            or before.st_uid != os.geteuid() or before.st_mode & 0o022 or not clear()):
        raise ValueError("unexpected reference index")
    with closing(sqlite3.connect(path.as_uri() + "?immutable=1&mode=ro", uri=True, timeout=0)) as db:
        db.executescript("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;")
        if db.execute("PRAGMA application_id").fetchone() != (0x53415249,):
            raise ValueError("unexpected index schema")
        stamps = _evidence_observations(db, now, status)
        select = ("SELECT f.quality, f.gaps, f.evidence FROM current c JOIN frames f ON f.id=c.seen "
                  "WHERE c.feed=? AND c.scope ")
        checks = [(key, "committed", "=", f"commit/public/{name}/catalog", "manifest_missing")
                  for key, name in _EVIDENCE_MANIFESTS]
        checks.extend((
            ("us_committed", "committed", "LIKE", "commit/%/us-shioaji-history/%", "no_committed_version"),
            ("us_current", "head", "LIKE", "head/%/us-shioaji-history/%", "no_head"),
        ))
        rows = {}
        pending = {}
        for key, feed, op, scope, gap in checks:
            stamp = stamps.get(feed)
            states = db.execute(select + op + " ? LIMIT 8", (feed, scope)).fetchall()
            if op == "=" and len(states) == 1 and isinstance(states[0][2], bytes) and len(states[0][2]) == 32:
                pending[key] = states[0][2].hex()
            if stamp is None or (now - stamp).total_seconds() > 10800:
                rows[key] = "unknown"
                continue
            if len(states) == 1 and states[0][0] == "partial" and json.loads(states[0][1]) == [gap]:
                rows[key] = "missing"
            elif 0 < len(states) < 8 and all(q == "verified" and json.loads(gaps) == [] for q, gaps, _ in states):
                rows[key] = "indexed"
            else:
                rows[key] = "unknown"
    if not clear() or metadata_signature(path.lstat()) != metadata_signature(before):
        raise ValueError("index changed during observation")
    if commits is not None:
        commits.update(pending)
    return rows, {key: stamp.isoformat() for key, stamp in stamps.items()}


_EVIDENCE_ARCHIVE_DIR = Path("/var/lib/stockagent/drive-migration/daily-index")
# Public counts for the exact, immutable retirement anchor used by checked_public.
_EVIDENCE_MEMBERS = {"taifex_public": 5, "training_recipes": 5, "tw_minute_source": 24,
                     "tw_minute_training": 3, "tw_public": 70}


def _archive_evidence(now, receipt, ledger, *, commits):
    """Join archive proofs to the precise indexed commit. Never alter local gap counts."""
    from stockagent.data_sync import reference_archive_evidence as archive

    if (receipt.name != "retired-reference-evidence.json"
            or ledger != receipt.with_name("current.json")):
        raise ValueError("unexpected archive pair")

    def signature():
        return tuple(metadata_signature(p.lstat()) for p in (receipt, ledger, archive.ANCHOR))

    before = signature()
    # The daily checker owns ledger validation. Read its large ledger exactly once.
    proof = archive.checked_public(receipt.parent, now=now)
    control, digest = archive.read(archive.ANCHOR, 16384)
    observed = _automation_read(receipt, 16384)
    if signature() != before or digest != archive.ANCHOR_SHA:
        raise ValueError("archive proof changed")
    result = {}
    for key, name in _EVIDENCE_MANIFESTS:
        row = observed["rows"][name]
        count = _EVIDENCE_MEMBERS[key]
        if (proof["rows"][name] == "archive_verified"
                and commits.get(key) == control["items"][name]["commit"]
                and type(row.get("expected")) is int and row["expected"] == count):
            result[key] = {"state": "archive_verified", "observed_at_utc": proof["observed_at_utc"],
                           "members": count, "expected": count, "restore_performed": False}
    return result


def _observed_policy_only(receipt):
    """An admission decision cannot establish account or quote permissions."""
    proof = receipt.get("provenance")
    return (receipt.get("scheduler") == "stockagent-shioaji-us-history.timer"
            and receipt.get("state") == "deferred" and receipt.get("reason") == "production_route_not_authorized"
            and receipt.get("next_eligible_timer_at_utc", False) is None
            and type(receipt.get("provider_calls")) is int and receipt["provider_calls"] == 0
            and receipt.get("market_data_response_verified") is False and isinstance(proof, dict)
            and proof.get("stage") == "route_admission" and proof.get("environment", False) is None
            and proof.get("simulation", False) is None and proof.get("login_attempted") is False
            and proof.get("query_attempted") is False)


def _evidence_schedule(now, *, index=_EVIDENCE_INDEX, hourly=_EVIDENCE_HOURLY, us=_EVIDENCE_US,
                       archive=_EVIDENCE_ARCHIVE_DIR / "retired-reference-evidence.json",
                       ledger=_EVIDENCE_ARCHIVE_DIR / "current.json"):
    result = {"rows": {key: "unknown" for key, _ in _EVIDENCE_MANIFESTS}
                      | {"us_committed": "unknown", "us_current": "unknown"}}
    errors = (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError, AttributeError)
    try:
        commits = {}
        result["rows"], result["index_observed"] = _evidence_index(index, now, commits=commits)
    except errors + (sqlite3.Error,):
        pass
    try:
        status = _automation_read(hourly, 4096)
        if (status.keys() <= {"version", "observed", "enabled", "last_check", "next_check"}
                and type(status["version"]) is int and status["version"] == 1 and type(status["enabled"]) is bool):
            stamp = _automation_time(status["observed"], now)
            if (now - stamp).total_seconds() <= 10800:
                job = {"observed": stamp.isoformat(), "enabled": status["enabled"]}
                if status.get("last_check"):
                    last = _automation_time(status["last_check"], now)
                    if last <= stamp:
                        job["last_check"] = last.isoformat()
                next_check = _evidence_next(status.get("next_check"), now)
                if job["enabled"] and next_check:
                    job["next"] = next_check
                result["hourly"] = job
    except errors:
        pass
    try:
        receipt = _automation_read(us, 16384)
        if (receipt.get("source") == "shioaji_us_equity_all_sessions_v1"
                and receipt.get("scheduler") in (None, "stockagent-shioaji-us-history.timer")):
            stamp = _automation_time(receipt["observed_at_utc"], now)
            if (now - stamp).total_seconds() <= 7200:
                job = {"observed": stamp.isoformat()}
                from stockagent.data_sync.storage_progress import classify_us_quote_validation
                validation = classify_us_quote_validation(receipt, now.timestamp())
                if validation == "production_route_not_authorized":
                    if _observed_policy_only(receipt):
                        job.update(validation=validation, policy_only=True)
                elif validation:
                    job["validation"] = validation
                result["us_receipt"] = job
    except errors:
        pass
    try:
        if commits:
            result["archive_rows"] = _archive_evidence(now, archive, ledger, commits=commits)
    except errors + (RuntimeError, ImportError):
        pass
    return result


def _continuous_acquisition(root: Path, now: datetime) -> dict:
    """Only the live collector's own receipts, no provider requests or queue scan."""
    task = root / "artifacts/operations/architecture-migration-20261212/one-cut/single-ops-2236"
    ops = task.parent / "single-ops-1052"
    try:
        area = (root / "data_finmind").resolve(strict=True)
        base = (area / "complement").resolve(strict=True)
        current = _automation_read(base / "worker_status.json", 16384)
        order = _activity_proof("smooth-order.json", "eaadd5136d519d210627616952d150b2224d1b4fa4bdef527837f571829ddca5", ops)
        anchor = _activity_proof("sustain-order.json", "e401663f64d7d5daaf75d9b3ab1d496fb713b253a29e07d5fe59e201625a84de", ops)
        adopted = (ops / "smooth-complement-ready.json").is_file()
        prefix, proof = ("smooth", order) if adopted else ("sustain", anchor)
        ready = _automation_read(ops / (prefix + "-complement-ready.json"), 4096)
        if (ready["controller_requests"] or ready["claims_cleared_or_rewritten"] or not ready["owner_changed"]
                or _automation_read(ops / (prefix + "-installed.json"), 4096)["after"] != proof["after"]
                or ready["runtime"] != proof["runtime"] or ready["child"] == proof["owners"]["complement"]["child"]):
            raise ValueError("unverified worker transition")
        at = _automation_time(ready["observed"], now)
        successor = ops.parent / "single-ops-1354"
        if adopted and (ops / "calendar-turn/ready.json").is_file():
            switch = ops / "calendar-turn"
            permit = _activity_proof("intent2.json", "3e4761f964813307b76e0bb6d4b1b2a1159c44bebc1fec7ba02261245e00e8f2", switch)
            newer = _activity_proof("ready.json", "becbdc94bf5d418db9c8985b19b4bc365b159dd398f4c229239e069f4610ca3c", switch)
            if (permit["owner"] != ready["child"] or any(permit["claims"].values())
                    or newer["controller_requests"] or newer["claims_cleared_or_rewritten"]
                    or not newer["owner_changed"] or newer["child"] == permit["owner"]):
                raise ValueError("unverified calendar transfer")
            ready = newer
        v40 = successor / "v40-turn"
        ticket = "0e0e3c9f404e512778d6d1e2e849cd88098e2d4e4857a992db853ed2619c64e4"
        queued = _activity_proof("v40-order.json", ticket, successor)
        switching = (v40 / "ready.json").is_file()
        version = 40 if switching else 39 if adopted else 38
        if switching:
            candidate = _automation_read(v40 / "ready.json", 4096)
            intent = _automation_read(v40 / "intent2.json", 4096)
            if (candidate["order"] != ticket or any(intent["claims"].values())
                    or intent["owner"] != ready["child"] or intent["unit"] != ready["unit"]
                    or queued["owners"]["complement"] != {k: ready[k] for k in ("unit", "child")}
                    or candidate["unit"]["InvocationID"] == ready["unit"]["InvocationID"]
                    or not candidate["owner_changed"] or candidate["child"] == ready["child"]
                    or candidate["runtime"] != queued["runtime"]
                    or candidate["claims_cleared_or_rewritten"] or candidate["controller_requests"]):
                raise ValueError("unverified grouped dispatch transition")
            ready = candidate
        wakeup = ops.parent / "single-ops-1501"
        handoff = wakeup / "wake-turn"
        change = _activity_proof("wake-order.json", "4be1d7a39c194aea5fad6c067b0da407ee08958dbdcaeafb42fc7a92aaecaba5", wakeup)
        swapped = (handoff / "ready.json").is_file()
        if not switching or change["owners"]["complement"] != {"unit":ready["unit"],"child":ready["child"]}:
            raise ValueError("dispatch parent changed")
        if swapped:
            taken = _automation_read(handoff / "intent2.json", 4096)
            receipt = _automation_read(handoff / "ready.json", 4096)
            installed = _automation_read(wakeup / "wake-installed.json",4096)
            if (receipt["order"] != "4be1d7a39c194aea5fad6c067b0da407ee08958dbdcaeafb42fc7a92aaecaba5" or installed["after"] != change["after"]
                    or installed["before"] != change["before"] or installed["dispatch"] or any(taken["claims"].values())
                    or taken["owner"] != ready["child"] or taken["unit"] != ready["unit"]
                    or receipt["unit"]["InvocationID"] == ready["unit"]["InvocationID"]
                    or receipt["runtime"] != change["runtime"] or receipt["child"] == ready["child"]
                    or not receipt["owner_changed"] or receipt["claims_cleared_or_rewritten"] or receipt["controller_requests"]):
                raise ValueError("dispatch handoff incomplete")
            ready = receipt
        relay = ops.parent / "single-ops-2134"
        ticket = _activity_proof("dispatch-order.json", "f2543a3fc5cd5796bfb0f60d7800fd0e08c8146468f6d2c35d7daafea0a88945", relay)
        relay_turn = relay / "dispatch-turn"
        replaced = (relay_turn / "ready.json").is_file()
        if not swapped or ticket["owners"]["complement"] != {"unit":ready["unit"],"child":ready["child"]}:
            raise ValueError("unverified predecessor")
        if replaced:
            newer = _automation_read(relay_turn / "ready.json", 4096)
            appeared = _automation_read(relay_turn / "intent2.json", 4096)
            bundle = _automation_read(relay / "dispatch-installed.json", 8192)
            if (newer["order"] != "f2543a3fc5cd5796bfb0f60d7800fd0e08c8146468f6d2c35d7daafea0a88945" or not newer["owner_changed"] or newer["controller_requests"]
                    or newer["claims_cleared_or_rewritten"] or not appeared["claims"] or any(appeared["claims"].values())
                    or appeared["unit"] != ready["unit"] or appeared["owner"] != ready["child"]
                    or newer["unit"]["InvocationID"] == ready["unit"]["InvocationID"]
                    or newer["child"] == ready["child"] or bundle["dispatch"]
                    or bundle["before"] != ticket["before"] or bundle["after"] != ticket["after"]
                    or newer["runtime"] != ticket["runtime"]):
                raise ValueError("unverified indexed dispatch transition")
            ready = newer
        live = _automation_time(current["observed_at_utc"], now)
        if (current["owner_pid"] != ready["child"] or current["phase"] not in {"running", "waiting"}
                or current["loaded_runtime_sha256"] != ready["runtime"] or live.timestamp() < at.timestamp() - 420):
            return dict(state="review", observed=live.isoformat())
        sample = _automation_read(base / "json_pipeline_last.json", 65536)
        seen = _automation_time(sample["observed_at_utc"], now)
        if seen < _automation_time(ready["observed"], now):
            return dict(state="observing", observed=live.isoformat(), worker_version=version)
        config = ("7be9d2f2a533b95e2a986aca68f3bc72ed4c9fb42d684440eba3e859c30c5649" if adopted
                  else "a83bc78b33d62b2b39804dca4c1ab260a4542e507557a2879c2826e9ad2e5095")
        if switching:
            config = "25866d5eb597f1519bee3a01282a3d0f8adfc637329614c43da6cbf8db3df781"
        if (sample["contract_version"] != version or sample["configuration_sha256"] != config
                or (now-max(live, seen)).total_seconds() > 1800
                or sample["failed_tasks"] != 0 or sample["retained_receipt_windows"]["failed"] != 0):
            return dict(state="review", observed=seen.isoformat())
        elapsed = sample["elapsed_seconds"]
        if type(elapsed) not in (float, int) or not 0 < elapsed <= 86400:
            raise ValueError("invalid elapsed time")
        held = (not adopted and ((ops / "smooth-complement-deferred.json").exists()
                                or now.timestamp() >= order["deadline"]))
        out = dict(state="collecting", observed=max(live, seen).isoformat(), batch_observed=seen.isoformat(),
                   worker_version=version, transition="active" if adopted else "review" if held else "draining",
                   batch_rps=round(_automation_count(sample["accepted_requests"]) / elapsed, 3),
                   accepted=_automation_count(sample["accepted_tasks"]), rows=_automation_count(sample["rows"]))
        if version == 39:
            out["transition"] = "review" if now.timestamp() >= queued["deadline"] else "draining"
        if switching:
            q = sample["response_queue"]
            if swapped:
                out["wakeup_turns"] = _automation_count(q["ready_before_wait_turns"])
                if replaced:
                    timing = sample["dispatch_cost"]
                    out["reused_reads"] = _automation_count(timing["traffic_reuses"])
                    reg = timing["registration"]
                    if _automation_count(reg["n"]) and type(reg["p95_ms"]) in (float, int) and 0 <= reg["p95_ms"] < 3600000:
                        out["preflight_ms"] = round(reg["p95_ms"], 1)
                else:
                    path = Path("/sys/fs/cgroup/system.slice/stockagent-dispatch-2134.service/cgroup.events")
                    if now.timestamp() > ticket["deadline"] or not path.exists() or b"populated 1" not in path.read_bytes().splitlines():
                        out["transition"] = "review"
                    else:
                        out["transition"] = "staging"
            elif (handoff / "intent2.json").is_file():
                out["transition"] = "switching"
            else:
                out["transition"] = "staged" if now.timestamp() < change["deadline"] else "review"

            joins = _automation_count(q["shared_commits"])
            groups = _automation_count(q["settlement_commits"])
            claims = _automation_count(q["admission_commits"])
            if q["enabled"] and 0 <= joins <= min(claims, groups) and q["grouped_results"] > 0:
                out["group_commits"] = groups + claims - joins
                out["grouped_results"] = _automation_count(q["grouped_results"])
        try:
            account = _automation_read(area / "account_status.json", 16384)
            paid = _automation_time(account["observed_at_utc"], now)
            used = _automation_count(account["provider_used_in_hour"])
            cap = _automation_count(account["official_requests_per_hour"])
            if used <= cap and cap > 0 and (now-paid).total_seconds() <= 300:
                if (adopted and cap == 20000 and sample.get("account_interval_seconds") == 0.18):
                    out["dispatch_ms"] = 180
                out.update(usage=used, capacity=cap, quota_at=paid.isoformat())
        except _ACTIVITY_ERRORS:
            pass
        try:
            sp = _activity_proof("sponsor-ready.json", "86d78206c939680378ea482b15405ce2bac40ad3c99b4a9213cd7eaacc0ce6cf", successor)
            sw = _automation_read(area / "sponsor/worker_status.json", 16384)
            sr = _automation_read(area / "sponsor/report_files/status.json", 32768)
            sa = _automation_time(sr["observed_at_utc"], now)
            attempted = _automation_count(sr["attempted_this_run"])
            peak = _automation_count(sr["peak_in_flight"])
            refill = _automation_count(sr["rolling_refills"])
            if (sp["child"] == sw["owner_pid"] and sw["phase"] in {"running", "waiting"}
                    and sw["loaded_runtime_sha256"] == ready["runtime"]
                    and 0 <= (now-_automation_time(sw["observed_at_utc"], now)).total_seconds() <= 900
                    and sa.timestamp() >= sp["at"] and 0 <= (now-sa).total_seconds() <= 900
                    and sr["dispatch_version"] == 2 and sr["pause_reason"] in ("batch_complete", "primary_ready")
                    and 0 < peak <= 8 and peak <= attempted and refill <= attempted):
                out.update(report_starts=attempted, report_refills=refill, report_peak=peak, report_at=sa.isoformat())
        except _ACTIVITY_ERRORS:
            pass
        # One bounded covering-index seek shared by every web reader. Keep
        # production provider usage independent of these local start rates.
        try:
            from datetime import timedelta
            path = area / "request_traffic.sqlite3"
            if path.is_file() and not path.is_symlink():
                end = now.astimezone(UTC)
                with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True, timeout=0)) as conn:
                    conn.execute("PRAGMA query_only=ON")
                    starts, minute, hour = conn.execute(
                        "SELECT coalesce(sum(started_at_utc>?),0),coalesce(sum(started_at_utc>?),0),count(*) "
                        "FROM requests INDEXED BY idx_finmind_requests_started "
                        "WHERE started_at_utc>? AND started_at_utc<=?",
                        ((end-timedelta(seconds=300)).isoformat(), (end-timedelta(seconds=60)).isoformat(),
                         (end-timedelta(hours=1)).isoformat(),
                         end.isoformat())).fetchone()
                if 0 <= minute <= starts:
                    out.update(recent_starts=_automation_count(minute), five_minute_starts=_automation_count(starts))
                    if hour >= starts and adopted and (now-at).total_seconds() >= 3600:
                        out["account_hour_starts"] = _automation_count(hour)
        except _ACTIVITY_ERRORS + (sqlite3.Error,):
            pass
        return out
    except _ACTIVITY_ERRORS:
        return dict(state="review")


def _paper_delta(root, now, result, cgroups):
    """Read the last verified day and the two small, ordered replay counters."""
    lab = root / "artifacts/operations/architecture-migration-20261212/one-cut"
    task = lab / "single-ops-1501/follow"
    v = task / "validation"
    span = lab / "single-paper-1501/follow"
    owner = _activity_proof("resume-owner.json", "2ab5430d0a84133414318a23368af1b69be4d3667817b39cb4d61999b211aead", task)
    waiter = _activity_proof("attached.json", "a6dce3b423c8ec13e64d847127d6c59a4c47429c4480d8aac36ab765191abfa6", v)
    sign = waiter["approved_order"]
    approved = _automation_read(span / "ready.json", 65536, raw=True)
    if hashlib.sha256(approved).hexdigest() != sign:
        raise ValueError("invalid price replay sources")
    ready = json.loads(approved)
    if (owner["info"] != waiter["owner"] or waiter["writer"] or ready["remaining"] != 13
            or result["fills"] != 292786 or ready["may_promote"] or len(ready["frozen"]) != 31
            or ready["resume_tip"] != "6c87dc9e6ec6f59cad0adce8a36eb39d08dd027ffa6f8940d51570482007d5d1"):
        raise ValueError("changed private boundary")
    def active(name):
        try:
            path = cgroups / ("stockagent-tail-" + name + "-1501.service") / "cgroup.events"
            with path.open("rb") as data:
                flags = data.read(256).splitlines()
            return b"populated 1" in flags and b"frozen 1" not in flags
        except OSError:
            return False
    last = (span / "work/progress.json").exists()
    work = (span if last else span.parent) / "work"
    pulse = (_automation_read(work / "progress.json", 4096) if last
             else _activity_proof("progress.json", "5fe0fa71d5700814c83bec6726ea043c16fab4102dd2f3a1056d461fcf211170", work))
    n = _automation_count(pulse["days"])
    asof = datetime.strptime(pulse["asof"], "%Y-%m-%d").date().isoformat()
    observed = _automation_time(pulse["at"], now)
    if (not 31 <= n <= 44 or not "2026-12-02" <= asof <= "2026-12-21"
            or last != (n > 31) or last != (asof > "2026-12-02")
            or (n == 44) != (asof == "2026-12-21") or pulse["may_promote"] is not False
            or pulse["status"] != "verified_private_close"):
        raise ValueError("unexpected simulation progress")
    raw = _automation_read(work / asof / "sealed.json", 65536, raw=True)
    seal = json.loads(raw)
    if (seal["day"] != asof or last and (seal["plan"] != ready["plan"] or seal["owner"] != ready["owner"])
            or seal["broker_orders"] or not seal["chronology"]["settlement_verified"]
            or seal["may_promote"] is not False or seal["status"] != pulse["status"]):
        raise ValueError("unverified paper day")
    def entries(name, count):
        lines = _automation_read(task / name, 32768, raw=True).splitlines()
        return [json.loads(b) for b in lines if b.startswith(b"{")][:count]
    # The 221 day prefix has an immutable closing seal. Never parse all previous logs on a poll.
    stats = [{"day":"2026-11-27", "fills":3132, "frames":1192, "seconds":549.54914}]
    stats.extend([{'day': '2026-11-30', 'frames': 550, 'seconds': 347.8793929290259, 'fills': 1479}, {'day': '2026-12-01', 'frames': 8, 'seconds': 32.77246330899652, 'fills': 1385}, {'day': '2026-12-02', 'frames': 271, 'seconds': 136.75036852800986, 'fills': 1093}])
    if last:
        stats.extend(entries("resume.log", n-31))
    dates = [s["day"] for s in stats]
    if (len(stats) != n-27 or sorted(set(dates)) != dates or dates[0] != "2026-11-27"
            or dates[-1] != asof or stats[-1]["fills"] != seal["funds"]["fills"]
            or (n == 31 and hashlib.sha256(raw).hexdigest() != ready["resume_tip"])):
        raise ValueError("unexpected replay log")
    result.update(batch=234, days=n+190, asof=asof, observed=observed.isoformat(), audited=196,
                  fills=374702 + sum(_automation_count(v["fills"]) for v in stats),
                  delta=True, booked=n+190)
    if (v / "accepted.json").exists():
        ack = _automation_read(v / "accepted.json", 65536)
        late = owner
        if (n != 44 or ack["invocation"] != late["info"]["InvocationID"] or ack["continuation"] != sign
                or ack["status"] != "verified_private_split_190_5_7_12_1_3_3_13_v1" or ack["verified_days"] != 234
                or ack["tip"] != hashlib.sha256(raw).hexdigest() or len(ack["sealed_days"]) != 44
                or ack["may_promote"] is not False or ack["broker_orders"]
                or ack["tail_totals"]["fills"] + 292786 != result["fills"]):
            raise ValueError("independent paper check mismatch")
        stopped = any((task / k).exists() for k in ("comparison/blocked.json", "suffix/blocked.json"))
        if not stopped:
            owner_root = lab / "single-ops-2134"
            bound = _activity_proof("milestone.json", "d7f9e98834e4179ee90c21fe8040c7dedf801cdfd70fb19490491010ec5c3294", owner_root)
            if (result["fills"] != bound["fills"] or bound["broker_orders"] or bound["days"] != 234
                    or bound["through"] != asof or bound["held"] != 440 or bound["valuation"] != 2160):
                raise ValueError("year-end proof changed")
            observed = _automation_time(bound["at"], now)
            recovery = owner_root / "restore"
            accepted = owner_root / "adopted.json"
            if accepted.is_file():
                ack2 = _automation_read(accepted, 16384)
                if (ack2["milestone"] != "d7f9e98834e4179ee90c21fe8040c7dedf801cdfd70fb19490491010ec5c3294" or ack2["broker_orders"] != 0
                        or ack2["readers"] != 8 or not ack2["new_ledger_confirmed"]):
                    raise ValueError("unconfirmed service transfer")
                return {}
            row = _automation_read(recovery / "progress.json", 32768)
            observed = _automation_time(row["observed_at"], now)
            stage = row["phase"]
            if stage == "independent_D_restore_verified" and (recovery / "restored.json").is_file():
                state = "handover"
            elif stage == "not_accepted":
                state = "recovery_review"
            else:
                path = cgroups / "stockagent-paper-before-2134b.service/cgroup.events"
                running = path.exists() and b"populated 1" in path.read_bytes().splitlines() and (now-observed).total_seconds()<600
                state = "restoring" if running else "recovery_review"
            result.update(year_closed=True)
            if stage in ("verify_fixed_live_signal","packing","independent_readback","independent_signal_restore",
                        "publish_fixed_carrier_to_D","copy_captured_members","copy_captured_member","waiting_for_D_sealed_object_capacity"):
                result["recovery_step"] = stage
            done, total = row.get("completed_bytes",row.get("bytes")), row.get("total_bytes")
            if type(done) is int and type(total) is int and 0 < done <= total < 2**53 and stage in ("independent_signal_restore", "verify_fixed_live_signal", "independent_readback"):
                result["phase_pct"] = round(100 * done / total, 1)
                if state == "restoring" and done < total and done > total*.1 and stage=="verify_fixed_live_signal":
                    result["phase_minutes"] = max(1, round(max(0,row["elapsed_s"]-100) * (total-done) / done / 60))
            return dict(result, state=state, audited=234, observed=observed.isoformat())
        return dict(result, state="blocked_delta" if stopped else "reconciled", audited=234,
                    observed=_automation_time(ack["at"], now).isoformat())
    if (v / "blocked.json").exists() or (v / "rejected.json").exists():
        return dict(result, state="stopped")
    if not active("audit"):
        return dict(result, state="stopped")
    if n == 44:
        return dict(result, state="checking")
    if not active("next"):
        return dict(result, state="stopped")
    # Frozen per-day frame counts from the approved input. A short session has
    # per-day setup costs even if there are only eight opening frames.
    workload = {'2026-11-30': 550, '2026-12-01': 8, '2026-12-02': 271, '2026-12-03': 204, '2026-12-04': 46, '2026-12-07': 177, '2026-12-08': 267, '2026-12-09': 8, '2026-12-10': 8, '2026-12-11': 8, '2026-12-14': 217, '2026-12-15': 280, '2026-12-16': 330, '2026-12-17': 315, '2026-12-18': 325, '2026-12-21': 1055}
    results = stats[1:]
    if (dates[1:] != list(workload)[:len(results)]
            or any(workload[row["day"]] != _automation_count(row["frames"]) for row in results)):
        raise ValueError("different replay workload")
    if results and (now - observed).total_seconds() < 1800:
        short = [row["seconds"] for row in results if row["frames"] == 8]
        long = [row for row in results if row["frames"] > 8]
        if short and long and all(0 < row["seconds"] < 86400 for row in results):
            baseline = sum(short) / len(short)
            cost = sum(row["seconds"] - baseline for row in long) / sum(row["frames"] - 8 for row in long)
            if 0 < cost < 300:
                left = list(workload.values())[len(results):]
                result["eta_minutes"] = max(1, round(sum(baseline + (size-8)*cost for size in left) / 60))
    return dict(result, state="running")


def _paper_replay_summary(root: Path, now: datetime, *, cgroups=Path("/sys/fs/cgroup/system.slice")) -> dict:
    """Require the audited prefix and the current offline job chain."""
    task = root / "artifacts/operations/architecture-migration-20261212/one-cut/single-ops-2236"
    if not (task / "revision/front.json").exists():
        return {}
    try:
        proof = _automation_read(task / "revision/audit/progress.json", 65536)
        if (proof["days"] != 190 or proof["issues"] or proof["asof"] != "2026-10-16"
                or proof["totals"]["strategy_days"] != 1520
                or proof["script"] != "a97b4510ce6ae64e1f8ea2bda606437f0455662ae8875165300c42eb608e8a65"):
            raise ValueError("front not accepted")
        return _paper_delta(root, now, dict(total=234, fills=_automation_count(proof["totals"]["fills"])), cgroups)
    except _ACTIVITY_ERRORS:
        return {"state": "review", "total": 234}


def _paper_last_summary(root: Path, now: datetime, *, cgroups=Path("/sys/fs/cgroup/system.slice")) -> dict:
    scope = root / "artifacts/operations/architecture-migration-20261212/one-cut"
    issued = scope / "single-ops-1333/last-issued.json"
    if not issued.exists():
        return {}
    state = "review"
    try:
        receipt = scope / "single-last-1333/verified.json"
        if receipt.exists():
            ack = _automation_read(receipt, 8192)
            if (ack["day"] == "2026-12-21" and ack["market"] == "tw_day_trade_100m"
                    and ack["ledger"] is False and ack["execution"] is False and ack["published"] is False
                    and ack["opening_sha256"] == "e826765dc9f0ecd97382fe3e1810806b019a12eaf59651d35105d63d0424dbce"):
                return {}
        else:
            with (cgroups / "stockagent-last-pin-1824.service/cgroup.events").open("rb") as f:
                flags = f.read(256).splitlines()
            if b"populated 1" in flags and b"frozen 1" not in flags:
                state = "running"
                log = scope / "single-ops-1824/pin-open.log"
                if log.resolve(strict=True) != log:
                    raise ValueError("redirected log")
                with os.fdopen(os.open(log, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as f:
                    st = os.fstat(f.fileno())
                    if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o022:
                        raise ValueError("unknown owner")
                    first = f.read(512).splitlines()
                    if b"waiting_on_existing_operator" in first and b"received_operator" not in first:
                        state = "queued"
    except _ACTIVITY_ERRORS:
        state = "review"
    return {"state": state, "observed": now.isoformat()}


def _paper_missing_summary(root: Path, now: datetime, *, cgroups=Path("/sys/fs/cgroup/system.slice")) -> dict:
    """Read the 13 bounded completion receipts, never per-stock data or account balances."""
    jobs = [["100m-20261130",15],["factorized_scale_separated_cash-20261201",1],["factorized_scale_separated_cash-20261209",3],["multi_basis-20261130",15],["multi_basis_22-20261130",15],["unit_mgda-20261201",1],["unit_mgda-20261209",3],["unit_mgda_2m_20261103-20261110",1],["unit_mgda_2m_20261103-20261125",1],["unit_mgda_2m_20261103-20261201",14],["unit_mgda_projection_l1-20261125",1],["unit_mgda_projection_l1-20261201",14],["v8_annual_log_cash-20261130",15]]
    scope = root / "artifacts/operations/architecture-migration-20261212/one-cut"
    completed = 0
    try:
        for job, count in jobs:
            f = scope / "single-ledger-1333/batch-output" / job / "verified.json"
            if not f.exists():
                continue
            row = _automation_read(f, 65536)
            pins = row["pins"]
            market = "tw_day_trade_" + job.rsplit("-", 1)[0]
            if (row["batch_sha256"] != "04a13537a18d12fc3fdd07285098920933b598d8c46f9df736f0a11b08066079"
                    or row["ledger_written"] is not False or row["published"] is not False
                    or row["market"] != market or not isinstance(pins, list) or len(pins) != count
                    or len({i["day"] for i in pins if i["market"] == market}) != count):
                raise ValueError("unknown backfill receipt")
            completed += count
        if completed == 99:
            return {}
        try:
            with (cgroups / "stockagent-feature-paper-1333.service/cgroup.events").open("rb") as stream:
                active = b"populated 1" in stream.read(256).splitlines()
        except OSError:
            active = False
        state = "review"
        if active:
            state = "running"
            # The offline owner writes fixed event labels to a private local log.
            # Only report a wait with an unmatched queue event. Never publish log contents.
            path = scope / "single-ops-1333/feature.log"
            if path.resolve(strict=True) != path:
                raise ValueError("redirected queue log")
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as f:
                st = os.fstat(f.fileno())
                if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o022:
                    raise ValueError("invalid owner")
                f.seek(max(0, st.st_size - 4096))
                events = f.read(4096).splitlines()
            if events and events[-1] == b"queued_for_source":
                state = "source"
        return {"state": state, "done": completed, "observed": now.isoformat()}
    except _ACTIVITY_ERRORS:
        return {"state": "unconfirmed"}


def _inference_summary(root: Path, now: datetime) -> dict:
    """One bounded local heartbeat. Do not read a model, financial ledger or trace."""
    try:
        # The artifacts entry is a legacy symlink. Read the fixed native owner path.
        v = _automation_read(root / "service_data/discord_bot/service_status.json", 512 * 1024)
        stamp = _automation_time(v["updated_at"], now)
        if (v["service"] != "stockagent-discord-bot" or v["simulation_only"] is not True
                or v["production_order_possible"] is not False):
            raise ValueError("unexpected owner")
        warm = v["startup_inference_warmup"]
        if (now - stamp).total_seconds() > 90:
            return {"state": "stale", "observed": stamp.isoformat()}
        if not v["run_id"] or warm["run_id"] != v["run_id"]:
            raise ValueError("mixed run")
        scheduled = v.get("scheduled_day_trade_markets")
        if (warm.get("status") == "pending" and warm.get("reason") == "no_warmup_receipt_from_current_process"
                and warm.get("model_cache_resident_ready") is False and warm.get("markets") == []
                and isinstance(scheduled, list) and 0 < len(scheduled) <= 512
                and isinstance(v.get("cuda_allocator"), dict) and v["cuda_allocator"].get("model_cache_entries") == 0):
            return {"state": "idle", "observed": stamp.isoformat(), "total": len(scheduled), "warmed": 0,
                    "prior": 0, "writer": 0}
        count = _automation_count(warm["ready_count"])
        total = _automation_count(warm["market_count"])
        waits = v["opening_input_dispatch"]["revision_waits"]
        if (not 0 <= count <= total or not total or not isinstance(waits, dict)
                or len(waits) > total or any(w not in ("prior_execution_head", "source_writer")
                                              for w in waits.values())):
            raise ValueError("unexpected progress")
        if warm["status"] == "ready" and count == total:
            state = "ready"
        elif warm["status"] in ("pending", "running", "warming") and not warm.get("error"):
            state = "warming"
        else:
            state = "review"
        result = {"state": state, "observed": stamp.isoformat(), "warmed": count, "total": total,
                  "prior": sum(w == "prior_execution_head" for w in waits.values()),
                  "writer": sum(w == "source_writer" for w in waits.values())}
        # A warm model still needs the prior session. Surface only a
        # signed-off gate state, never raw error strings or financial data.
        try:
            close = _automation_read(root / "artifacts/data_refresh/tw_public/completed_session/latest.json", 65536)
            if close.get("status") == "waiting_source" and close.get("reason") == "publication_pending":
                pending = _automation_time(close["observed_at_taipei"], now)
                if 0 <= (now - pending).total_seconds() <= 3600:
                    result["close_pending_at"] = pending.isoformat()
            checked = _automation_time(close["completed_at_taipei"], now)
            gate = close["capacity_admission"]
            if (close["status"] == "capacity_deferred" and gate["state"] == "deferred"
                    and gate["reason"] == "physical_backing_reserve"
                    and gate["minimum_free_bytes"] == 64 * 1024**3
                    and 0 <= (now - checked).total_seconds() <= 86400):
                result["close_deferred_at"] = checked.isoformat()
        except _ACTIVITY_ERRORS:
            pass
        # PyTorch is already sampled by the model owner. Never start CUDA to monitor it.
        allocator = v.get("cuda_allocator")
        if isinstance(allocator, dict) and allocator.get("status") == "available":
            used = allocator.get("allocated_bytes")
            reserved = allocator.get("reserved_bytes")
            if type(used) is int and type(reserved) is int and 0 <= used <= reserved < 2**53:
                result["gpu"] = {"allocated": used, "reserved": reserved}
        try:
            receipt = _automation_read(root / "artifacts/data_refresh/tw_day_trade_eligibility/latest.json", 32768)
            import re
            m = re.search(r"physical_backing_reserve; physical_free_bytes=(\d+) required_bytes=(\d+)",
                          str(receipt.get("last_error", "")))
            if (m and receipt.get("status") != "ok" and receipt.get("observed_rule_date")
                    == stamp.astimezone().date().isoformat() and int(m[1]) < int(m[2])):
                result["capacity_shortfall"] = _automation_count(int(m[2]) - int(m[1]))
        except _ACTIVITY_ERRORS:
            pass
        return result
    except _ACTIVITY_ERRORS:
        return {"state": "unconfirmed"}


def _automation_schedule(*, now, base=_AUTOMATION_ROOT, units=None, cold_path=None):
    """One batch on the existing refresh timer. Neither the HTTP server nor browser polls units."""
    from stockagent.live.data_monitor_dashboard import _systemd_property_sets, _systemd_time, _systemd_monotonic_time

    pairs = {"git": "stockagent-daily-git", "drive": "stockagent-drive-daily-index",
             "observer": "stockagent-migration-progress",
             "reference_index": "stockagent-reference-index-143",
             "us_history": "stockagent-shioaji-us-history"}
    storage = "stockagent-storage-lifecycle.service"
    if units is None:
        names = [name + suffix for name in pairs.values() for suffix in (".service", ".timer")]
        units = _systemd_property_sets(tuple(names + [storage, _COLD_UNIT, pairs["drive"] + ".path"]),
            ("LoadState", "ActiveState", "SubState", "MainPID", "Triggers",
             "NextElapseUSecRealtime", "NextElapseUSecMonotonic"), timeout=1.0)
    result = {"version": 1, "observed": now.isoformat()}
    for key, name in pairs.items():
        service = name + ".service"
        owner = units.get(service, {})
        timer = units.get(name + ".timer", {})
        job = {"active": owner.get("ActiveState") in {"active", "activating", "reloading"}}
        for suffix in (("timer", "path") if key == "drive" else ("timer",)):
            unit = units.get(name + "." + suffix)
            if unit and "ActiveState" in unit and "LoadState" in owner:
                job[suffix] = (unit.get("LoadState") == owner["LoadState"] == "loaded"
                               and unit["ActiveState"] == "active" and service in unit.get("Triggers", "").split())
        if job.get("timer"):
            next_times = (_systemd_time(timer.get("NextElapseUSecRealtime")),
                          _systemd_monotonic_time(timer.get("NextElapseUSecMonotonic")))
            future = [stamp for stamp in next_times if stamp and 0 < (stamp - now).total_seconds() < 86400 * 2]
            if future:
                job["next"] = min(future).isoformat()
        result[key] = job
    if base == _AUTOMATION_ROOT:
        result["evidence_checks"] = _evidence_schedule(now)
        result["activity"] = activity = {}
        try:
            route = _activity_route()
            if route:
                activity["forex"] = route
        except _ACTIVITY_ERRORS:
            activity["forex"] = "unconfirmed"
        try:
            route17, producer = _join_activity(now)
        except _ACTIVITY_ERRORS:
            route17 = producer = {"stage": "unconfirmed"}
        if producer:
            activity["finlab_source"] = producer
        try:
            delta = _pair_deltas(now)
            if delta:
                if delta["verified"] == 606:
                    prior = _activity_proof("single-ops-1141/pair-backup.json", "56108aa4807cb52f79dc14280a92da82ef2d5a0c590cf0e3e9a77174937e1a67")
                    items = prior["items"]
                    if (prior["verified"] != 3 or prior["readback"] is not False
                            or set(items) != {"744", "594", "control"} or not all(x["verified"] is True for x in items.values())
                            or items["744"]["bytes"] + items["594"]["bytes"] != delta["stored"]):
                        raise ValueError("changed provider receipts")
                    delta["provider"] = 3
                    reader = _activity_proof("single-cut-1320/live.json", "9c43b8c75bf3e8d8578cb218635ac034c5a4ae3f39073cd79ff8a27057f6cc9e")
                    if (reader["installed"] is not True or reader["changed"] != 842 or reader["after"] != 39
                            or reader["exact"] != 3 or reader["smoke"]["checked"] != 17 or reader["old_payloads"]):
                        raise ValueError("mismatched generation")
                    delta.update(bound=reader["changed"], retained=reader["after"],
                                 observed=_automation_time(reader["at"], now).isoformat())
                    if activity.get("forex") == "journal":
                        delta["wait"] = "forex"
                    delta["handover"] = route17
                    try:
                        stop = _automation_read(_ACTIVITY_ROUTE.with_name("route17-1320") / "closed.json", 8192)
                    except FileNotFoundError:
                        pass
                    else:
                        base17 = _ACTIVITY_ROUTE.with_name("route17-1320")
                        index = _activity_proof("index.json", stop["index"], root=base17)
                        offer = _activity_proof("offer.json", stop["ticket"], root=base17)
                        if (stop["paired"] != 2 or stop["objects"] != 2 or stop["open_intents"]
                                or stop["allocated"] != 7092801536 or stop["release"] is not True
                                or stop["source_originals"] != 0 or stop["originals"] != 0
                                or stop["reader"] != reader["reader"] or offer["reader"] != stop["reader"]
                                or offer["expected"] != 2 or index["active"] is not True
                                or index["retained"] != 39 or index["current_old_edges"]):
                            raise ValueError("unexpected pair")
                        for name in ("native", "000-intent"):
                            rec = _activity_proof(name + ".json", stop["native" if name == "native" else "intent"],
                                                  root=_ACTIVITY_ROUTE.with_name("route17-1320"))
                            if rec["ticket"] != stop["ticket"]:
                                raise ValueError("unlinked pair")
                            if name == "native" and (rec["count"] != 2 or rec["release"] != stop["allocated"]
                                                     or rec["batch"] != [stop["intent"]]):
                                raise ValueError("unverified allocation")
                        delta = None
                if delta:
                    activity["partial_archives"] = delta
        except _ACTIVITY_ERRORS:
            activity["partial_archives"] = {"unconfirmed": True}
    if cold_path is None and base == _AUTOMATION_ROOT:
        cold_path = _COLD_RECEIPT
    if cold_path is not None:
        try:
            cold = _automation_cold(cold_path, units.get(_COLD_UNIT, {}), now)
            if cold:
                result["cold_verify"] = cold
        except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError, AttributeError):
            result["cold_verify"] = {"unavailable": True}
    for key, read in (("git", _automation_git), ("drive", _automation_drive),
                      ("taifex", lambda directory, stamp: _automation_ticks(directory, units.get(storage, {}), stamp, activity=result.get("activity")))):
        try:
            facts = read(base, now)
            if facts is not None:
                result.setdefault(key, {}).update(facts)
        except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError, AttributeError):
            result.setdefault(key, {})["unavailable"] = True
    return result


_D_ALLOCATION_RECEIPT = Path("/root/.local/share/stockagent/architecture-migration-20261212/"
                             "d-inventory-1024/summary.json")
_D_ALLOCATION_ROLES = frozenset("primary training protected backup other_current history staging unclassified".split())


def _d_allocation(path: Path, *, now: datetime, total_bytes: int | None = None):
    """Exclusive NTFS allocation by role. Never estimate it from logical reference lengths."""
    try:
        before = path.lstat()
        if before.st_nlink != 1 or stat.S_IMODE(before.st_mode) not in (0o400, 0o600):
            raise ValueError("unexpected inventory mode")
        data = _automation_read(path, 16 * 1024)
        if (metadata_signature(before) != metadata_signature(path.lstat())
                or data["contract"] != "stockagent.d.inventory.1024.v1" or data["hardlinks_once"] is not True
                or type(data["complete"]) is not bool or data["scope"] not in {"packed", "project"}
                or type(data["observed_at_epoch"]) not in (int, float) or data["observed_at_epoch"] <= 0):
            raise ValueError("unexpected inventory receipt")
        stamp = _automation_time(data["observed_at_epoch"], now)
        total = _automation_count(data["allocated_bytes"])
        roles = data["categories"]
        if not isinstance(roles, dict) or not roles or not roles.keys() <= _D_ALLOCATION_ROLES:
            raise ValueError("unexpected allocation classes")
        counts = {name: _automation_count(value) for name, value in roles.items()}
        if sum(counts.values()) != total or (total_bytes is not None and total > _automation_count(total_bytes)):
            raise ValueError("unbalanced inventory")
        return dict(observed_at_utc=stamp.isoformat(), scope=data["scope"], complete=data["complete"],
                    allocated_bytes=total, categories=counts, stale=(now - stamp).total_seconds() > 12 * 3600)
    except (ValueError, TypeError, KeyError, OSError, RecursionError, OverflowError):
        # An incomplete or untrusted observation cannot hide capacity, schedules or other nodes.
        return None


def _storage_preview(repo_root: Path, *, now: datetime) -> dict[str, object]:
    """Use the fleet observer's existing clocks and sanitizers, without its tree or job history."""
    from stockagent.data_sync import storage_monitor as monitor
    from stockagent.service_layout import service_path

    def load(name):
        path = service_path("data_monitor/" + name + ".json", root=repo_root)
        try:
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_size > monitor.MAX_SNAPSHOT_BYTES
                    or info.st_mode & 0o022 or info.st_uid != os.geteuid()):
                return {}
            return monitor.read_snapshot(path)
        except (OSError, ValueError, RecursionError):
            return {}

    def take(row, keys):
        return {k: row.get(k) for k in keys.split()} if isinstance(row, dict) else None

    snap = load("storage_status")
    if snap.get("contract") != monitor.CONTRACT or not monitor.epoch(snap.get("generated_at_utc")):
        raise ValueError("missing storage observation")
    ops = snap.get("operations") or {}
    # Only evidence needed by the existing disclosure badge enters the task sanitizer.
    tasks = [row for row in ops.get("tasks", []) if isinstance(row, dict)
             and row.get("kind") == "packed_archive_total"]
    schedules = [row for row in ops.get("schedules", []) if isinstance(row, dict)
                 and row.get("id") in _SCHEDULES_ON_OVERVIEW]
    slim = dict(contract=monitor.CONTRACT, generated_at_utc=snap["generated_at_utc"],
                volumes=[take(v, "id capacity contained_in") for v in snap.get("volumes", [])],
                operations={**take(ops, "contract observed_at_utc"), "tasks": tasks, "schedules": schedules},
                d_backup_inventory=load("d_backup_inventory"), d_pack_layout=load("d_pack_layout"))
    projection = monitor.public_status(slim, now=now.timestamp())
    nodes = []
    for node in projection["nodes"]:
        volumes = []
        for volume in node["volumes"]:
            cap = take(volume["capacity"], "state complete observed_at_utc available_bytes used_bytes total_bytes")
            if cap["state"] not in {"measured", "partial", "unavailable", "unknown", "stale"}:
                cap["state"] = "unknown"
            volumes.append({**take(volume, "id label"), "capacity": cap})
        nodes.append({**take(node, "id label"), "volumes": volumes})
    public_ops = projection["operations"]
    current = {}
    for task in public_ops["tasks"]:
        key = (task.get("node_id"), task.get("subject") or task["id"])
        if key not in current or (task["observed_at_utc"] or "") >= (current[key]["observed_at_utc"] or ""):
            current[key] = task
    reclaimed = sum((row.get("metrics") or {}).get("archive_D_reclaimed_bytes") or 0 for row in current.values())
    disk_total = next((v["capacity"]["total_bytes"] for n in nodes if n["id"] == "penguin"
                       for v in n["volumes"] if v["id"] == "penguin-d"), None)
    return dict(version=1, generated_at_utc=projection["generated_at_utc"], nodes=nodes,
                d_allocation=_d_allocation(_D_ALLOCATION_RECEIPT, now=now, total_bytes=disk_total),
                operations={**take(public_ops, "state observed_at_utc"),
                            "reclaimed": monitor.nonnegative(reclaimed) if public_ops["observed_at_utc"] else None,
                            "schedules": [take(row, "id label registered mode timer_active stale owner_state "
                                               "owner_running next_check_at_utc") for row in public_ops["schedules"]]},
                d_backup_inventory=take(projection["d_backup_inventory"], "observed_at_utc stale total_files total_bytes"),
                d_pack_layout=take(projection["d_pack_layout"], "observed_at_utc stale dataset_count incomplete_datasets "
                                   "present_allocated_bytes_hardlinks_once"))


def _work_handoff(row, item, now):
    """Accept only a current owner's explicit signal. A monitor timer never implies a worker."""
    key = row["id"]
    if key == "e_reclaim" and row["unit"] == "bytes":
        split = [item.get(k) for k in ("protected_bytes", "reader_bytes", "reader_tables")]
        if (not row["stale"] and all(type(i) is int and 0 <= i < 2**53 for i in split)
                and row.get("total") is not None and row.get("released_bytes") is not None
                and split[0] + split[1] + row["released_bytes"] == row["total"]):
            row.update(protected_bytes=split[0], reader_bytes=split[1], reader_tables=split[2])
        done, total = item.get("backup_done"), item.get("backup_total")
        if type(done) is int and type(total) is int and 0 <= done <= total < 2**53 and total:
            row.update(backup_done=done, backup_total=total)
            state = item.get("backup_state")
            if isinstance(state, str) and state in {"running", "waiting", "blocked", "completed", "stale"}:
                if state == "completed" and done != total:
                    state = "stale"
                try:
                    stamp = _automation_time(item.get("backup_observed"), now)
                    row["backup_observed"] = stamp.isoformat()
                    backup_limit = 2100 if "reader_tables" in row and state == "completed" else 300
                    row["backup_state"] = state if (now - stamp).total_seconds() <= backup_limit else "stale"
                except (ValueError, TypeError, OverflowError, OSError):
                    row["backup_state"] = "stale"
    if key in ("tw", "finmind"):
        if (not row["stale"] and row["unit"] == "datasets" and row["state"] == "waiting"
                and row.get("reason") == "schedule" and item.get("automation") == "armed"
                and row.get("current") == 0 and row.get("total") == 1):
            row["automation"] = "armed"
        return
    if key not in _HANDOFF_UNITS:
        return
    review = key in _REVIEW_JOBS
    if review and any(k in item for k in _REVIEW_FIELDS):
        # Coverage and physical release have different denominators. Never derive either
        # from the other, or merge counters from different receipt generations.
        counts = {k: item.get(k) for k in _REVIEW_FIELDS}
        if (row["unit"] != "objects" or any(type(v) is not int or not 0 <= v < 2**53 for v in counts.values())
                or counts["released_objects"] > counts["candidate_objects"]
                or counts["candidate_objects"] > row.get("total", -1)
                or counts["released_bytes"] > counts["candidate_bytes"]
                or counts["verified_objects"] > counts["verify_total"]
                or (not counts["released_objects"] and counts["released_bytes"])):
            if not row["stale"]:
                row.update(automation="unconfirmed", reason="evidence")
            return
        row.update(counts)
    if row["stale"]:
        return
    reason = item.get("reason")
    if isinstance(reason, str) and (reason in _HANDOFF_REASONS or (review and reason in _REVIEW_REASONS)):
        row["reason"] = reason
    if "automation" not in item or row["state"] == "completed":
        return
    mode = item["automation"]
    if (row["unit"] != _HANDOFF_UNITS[key] or not isinstance(mode, str)
            or row["state"] not in _HANDOFF_STATES.get(mode, ())
            or (mode != "running" and "reason" not in row)
            or (key == "e_reclaim" and (row.get("current") is None
                or row.get("current") != row.get("released_bytes")
                or row.get("total") is None or row.get("total") != row.get("bytes")))):
        row["automation"] = "unconfirmed"
        return
    row["automation"] = mode
    if key == "reclaim" and mode == "blocked" and isinstance(item.get("stopped"), str):
        try:
            stopped = _automation_time(item["stopped"], now)
            if stopped <= datetime.fromisoformat(row["observed"]):
                row["stopped"] = stopped.isoformat()
        except (ValueError, TypeError, OverflowError, OSError):
            pass
    if mode == "armed" and isinstance(item.get("next"), str):
        # Optional event time, never an ETA. Keep an invalid hint local to this job.
        try:
            trigger = datetime.fromisoformat(item["next"])
            if trigger.tzinfo is not None and trigger > now:
                row["next"] = trigger.astimezone(UTC).isoformat()
        except (ValueError, OverflowError):
            pass


def _current_work(repo_root: Path, *, now: datetime) -> dict[str, object]:
    """Attach only validated aggregate counts. An absent source must not block regular publishing."""
    def count(value: object) -> int:
        if type(value) is not int or not 0 <= value < (1 << 53):
            raise ValueError("invalid aggregate")
        return value

    def timestamp(value: str) -> datetime:
        when = datetime.fromisoformat(value)
        if when.tzinfo is None or (when - now).total_seconds() > 10:
            raise ValueError("invalid source clock")
        return when.astimezone(UTC)

    def unique(pairs: list[tuple]) -> dict:
        data = dict(pairs)
        if len(data) != len(pairs):
            raise ValueError("duplicate key")
        return data

    try:
        path = repo_root / _WORK_FILE
        if path.resolve(strict=True) != path:
            raise ValueError("unexpected location")
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(path, flags), "rb") as stream:
            before = os.fstat(stream.fileno())
            if (not stat.S_ISREG(before.st_mode) or before.st_size > 65536 or before.st_nlink != 1
                    or before.st_mode & 0o022 or before.st_uid != os.geteuid()):
                raise ValueError("untrusted projection")
            raw = stream.read(65537)
            if (len(raw) != before.st_size or metadata_signature(before) != metadata_signature(path.lstat())
                    or metadata_signature(before) != metadata_signature(os.fstat(stream.fileno()))):
                raise ValueError("changed projection")
        source = json.loads(raw, object_pairs_hook=unique)
        if count(source["version"]) != 1 or not isinstance(source["jobs"], list) or len(source["jobs"]) > 128:
            raise ValueError("unexpected work contract")
        observed = timestamp(source["observed"])
        latest = {}
        for item in source["jobs"]:
            key = item["id"]
            when = timestamp(item.get("observed", source["observed"]))
            if key not in _JOB_IDS or item["state"] not in _JOB_STATES or when > observed:
                raise ValueError("invalid job identity")
            if key not in latest or when >= latest[key][0]:
                latest[key] = (when, item)
        jobs = []
        for key, (when, item) in latest.items():
            state = item["state"]
            if state == "completed" and key not in _REVIEW_JOBS:
                continue
            if item["unit"] not in _JOB_UNITS:
                raise ValueError("invalid work units")
            row = dict(id=key, observed=when.isoformat(), state=state, unit=item["unit"],
                       stale=(now - when).total_seconds() > (2100 if key in ("pack_review", "head_review") else 300))
            fields = ("current", "total", "bytes")
            if key not in _REVIEW_JOBS:
                fields += ("released_bytes",)
            for field in fields:
                if item.get(field) is not None:
                    row[field] = count(item[field])
            if state == "completed" and (not row.get("total") or row.get("current") != row["total"] or row["unit"] != "objects"):
                continue
            if "total" in row and row.get("current", 0) > row["total"]:
                raise ValueError("invalid progress")
            if isinstance(item.get("reason"), str) and item["reason"] in _WAIT_REASONS:
                row["reason"] = item["reason"]
            _work_handoff(row, item, now)
            eta = item.get("eta_seconds")
            if (state in {"running", "verifying"} and not row["stale"]
                    and row.get("automation") != "unconfirmed"
                    and isinstance(eta, list) and len(eta) == 2
                    and all(type(x) in (float, int) for x in eta)
                    and 0 <= eta[0] <= eta[1] <= 366 * 86400):
                row["eta_seconds"] = [round(x) for x in eta]
            jobs.append(row)
        result = dict(version=1, observed=observed.isoformat(), stale=(now - observed).total_seconds() > 300,
                      jobs=jobs)
        backup = source.get("backup")
        if backup is not None:
            at = timestamp(backup["observed"])
            if at > observed:
                raise ValueError("invalid backup clock")
            result["backup"] = dict(observed=at.isoformat(), objects=count(backup["objects"]),
                                    bytes=count(backup["bytes"]))
        return result
    except (OSError, KeyError, ValueError, TypeError, AttributeError, RecursionError, OverflowError):
        return {"version": 1, "unavailable": True}


def _write_public_summary_snapshot(
    status_path: Path, payload: dict[str, object],
) -> Path:
    """Bind the small first-paint payload to exactly one full status generation."""

    signature = metadata_signature(status_path.stat())
    digest = hashlib.sha256()
    with status_path.open("rb") as stream:
        if metadata_signature(os.fstat(stream.fileno())) != signature:
            raise ValueError("data-monitor status changed before summary read")
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
        if metadata_signature(os.fstat(stream.fileno())) != signature:
            raise ValueError("data-monitor status changed during summary read")
    if metadata_signature(status_path.stat()) != signature:
        raise ValueError("data-monitor status changed after summary read")
    output = status_path.with_name("public_summary.json")
    _atomic_json(
        output,
        {
            "schema_version": 1,
            "read_only": True,
            "production_control_possible": False,
            "source_signature": list(signature),
            "source_sha256": digest.hexdigest(),
            "projection": project_data_monitor_summary(payload),
        },
        compact=True,
        strict_json=True,
    )
    return output


def _stable_feature_digest(path: Path, expected: list[int]) -> str | None:
    try:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            if _feature_source_signature(os.fstat(stream.fileno())) != expected:
                return None
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
            if _feature_source_signature(os.fstat(stream.fileno())) != expected:
                return None
        if _feature_source_signature(path.stat()) != expected:
            return None
        return digest.hexdigest()
    except OSError:
        return None


def _write_feature_reuse_receipt(
    path: Path, fields: int, *, validated_contract: bool = False,
    feature_revision: str | None = None,
    source_metadata_sha256: str | None = None,
    source_observation_root: str | None = None,
    source_verified_at_utc: str | None = None,
    preview: dict[str, object] | None = None,
    source_pages: dict[str, list[dict[str, object]]] | None = None,
) -> None:
    """Publish a compact proof only after the complete snapshot is stable."""
    try:
        if not validated_contract:
            def reject_nonfinite(value: str) -> None:
                raise ValueError(f"non-finite feature JSON: {value}")

            payload = json.loads(path.read_bytes(), parse_constant=reject_nonfinite)
            if (
                not isinstance(payload, dict)
                or payload.get("schema_version") != 1
                or payload.get("read_only") is not True
                or payload.get("production_control_possible") is not False
                or not isinstance(payload.get("rows"), list)
                or len(payload["rows"]) != fields
            ):
                return
        signature = _feature_source_signature(path.stat())
        digest = _stable_feature_digest(path, signature)
        if digest is not None:
            revision_binding = _feature_revision_binding(
                signature, digest, fields, feature_revision,
                source_metadata_sha256,
            )
            receipt: dict[str, object] = {
                "schema_version": 3,
                "read_only": True,
                "production_control_possible": False,
                "source_signature": signature,
                "source_sha256": digest,
                "fields": fields,
                "receipt_sha256": _feature_reuse_checksum(signature, digest, fields),
                "feature_revision": feature_revision if revision_binding else None,
                "feature_revision_sha256": revision_binding,
                "source_metadata_sha256": source_metadata_sha256,
            }
            observation_binding = _feature_observation_binding(
                signature, digest, fields, source_observation_root,
            )
            if observation_binding is not None:
                receipt["source_observation_root"] = source_observation_root
                receipt["source_observation_sha256"] = observation_binding
                if source_verified_at_utc is not None:
                    receipt["source_verified_at_utc"] = source_verified_at_utc
            if preview is not None and valid_feature_page_preview(preview, fields=fields):
                receipt["first_page_preview"] = preview
                receipt["first_page_preview_sha256"] = _feature_preview_checksum(
                    digest, preview,
                )
                if source_pages is not None and valid_feature_source_pages(
                    source_pages, fields=fields,
                ):
                    try:
                        pages_path = _feature_source_pages_path(path)
                        _atomic_json(
                            pages_path,
                            {
                                "schema_version": 1,
                                "read_only": True,
                                "production_control_possible": False,
                                "source_signature": signature,
                                "source_sha256": digest,
                                "fields": fields,
                                "pages": source_pages,
                            },
                            compact=True, strict_json=True, sort_keys=False,
                            max_bytes=FEATURE_SOURCE_PAGES_MAX_BYTES,
                        )
                        pages_signature = _feature_source_signature(pages_path.stat())
                        pages_digest = _stable_feature_digest(pages_path, pages_signature)
                        if pages_digest is not None:
                            receipt["source_pages_sha256"] = pages_digest
                    except (OSError, ValueError, UnicodeError, TypeError) as exc:
                        print(json.dumps({
                            "event": "feature_source_pages_projection_failed",
                            "error_type": type(exc).__name__,
                        }), flush=True)
            _atomic_json(_feature_reuse_receipt_path(path), receipt, compact=True)
    except (OSError, ValueError, UnicodeError, TypeError):
        # This is an optional acceleration receipt. The next run will validate
        # and parse the full source rather than weaken the publication gate.
        pass


def _current_feature_snapshot(
    path: Path, *, feature_revision: str | None = None,
    source_metadata_sha256: str | None = None,
    source_observation_root: str | None = None,
    allow_stale_dependencies: bool = False,
) -> int | None:
    """Validate field count; retained generations require an intact prior proof."""

    dependencies = (
        REPO_ROOT / "artifacts/live/data_monitor/record_inventory_cache.json",
        REPO_ROOT / "stockagent/live/data_monitor_inventory.py",
        REPO_ROOT / "stockagent/live/data_monitor_record_store.py",
        REPO_ROOT / "stockagent/live/data_monitor_dashboard.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_receipt.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_pages.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_shards.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_math.py",
        REPO_ROOT / "stockagent/live/data_monitor_feature_projection.py",
        REPO_ROOT / "configs/data_sync/packed_datasets.json",
        REPO_ROOT / "data_tw_public/dataset_manifest.json",
        Path(__file__),
    )

    def dependencies_current(snapshot_mtime: int, *, revision_bound: bool) -> bool:
        if allow_stale_dependencies:
            return True
        if not revision_bound:
            from stockagent.live.data_monitor_record_store import cache_file
            cache = dependencies[0]
            if cache.exists() and cache_file(cache).stat().st_mtime_ns > snapshot_mtime:
                return False
        return not any(
            dependency.stat().st_mtime_ns > snapshot_mtime
            for dependency in (dependencies[1:] if revision_bound else dependencies)
            if dependency.exists()
        )

    try:
        signature = _feature_source_signature(path.stat())
        snapshot_mtime = signature[3]
        receipt = json.loads(_feature_reuse_receipt_path(path).read_bytes())
        if source_observation_root is not None:
            observation_binding = _feature_observation_binding(
                signature, receipt.get("source_sha256"), receipt.get("fields"), source_observation_root,
            ) if isinstance(receipt, dict) else None
            if (
                not isinstance(receipt, dict)
                or observation_binding is None
                or receipt.get("source_observation_root") != source_observation_root
                or receipt.get("source_observation_sha256") != observation_binding
            ):
                return None
        revision_bound = (
            isinstance(receipt, dict)
            and isinstance(feature_revision, str)
            and len(feature_revision) == 32
            and receipt.get("feature_revision") == feature_revision
            and (
                source_metadata_sha256 is None
                or receipt.get("source_metadata_sha256") == source_metadata_sha256
            )
            and receipt.get("feature_revision_sha256") == _feature_revision_binding(
                signature, receipt.get("source_sha256"), receipt.get("fields"),
                feature_revision, source_metadata_sha256,
            )
        )
        requires_binding = (
            source_metadata_sha256 is not None
            or (
                isinstance(receipt, dict)
                and isinstance(feature_revision, str)
                and receipt.get("feature_revision") is not None
            )
        )
        if requires_binding and not revision_bound:
            return None
        if not dependencies_current(snapshot_mtime, revision_bound=revision_bound):
            return None
        if (
            isinstance(receipt, dict)
            and receipt.get("schema_version") == 3
            and receipt.get("read_only") is True
            and receipt.get("production_control_possible") is False
            and receipt.get("source_signature") == signature
            and isinstance(receipt.get("fields"), int)
            and not isinstance(receipt["fields"], bool)
            and 0 <= receipt["fields"] <= 10_000_000
            and isinstance(receipt.get("source_sha256"), str)
            and len(receipt["source_sha256"]) == 64
            and receipt.get("receipt_sha256") == _feature_reuse_checksum(
                signature, receipt["source_sha256"], receipt["fields"]
            )
            and _stable_feature_digest(path, signature) == receipt["source_sha256"]
            and dependencies_current(snapshot_mtime, revision_bound=revision_bound)
        ):
            return receipt["fields"]
    except (OSError, ValueError, UnicodeError, TypeError):
        pass
    if allow_stale_dependencies:
        # Deferral may retain a previously validated generation, but must not
        # manufacture a new receipt or update its original generation time.
        return None
    if source_metadata_sha256 is not None or source_observation_root is not None:
        # A full JSON parse proves the file contract, not that its labels were
        # projected from today's public metadata and observed source identities.
        # Rebuild on missing/damaged binding; parsing cannot prove provenance.
        return None
    try:
        signature = _feature_source_signature(path.stat())
        with path.open("rb") as stream:
            if _feature_source_signature(os.fstat(stream.fileno())) != signature:
                return None
            encoded = stream.read()
            if _feature_source_signature(os.fstat(stream.fileno())) != signature:
                return None
        if _feature_source_signature(path.stat()) != signature:
            return None
        if not dependencies_current(signature[3], revision_bound=False):
            return None
        def reject_nonfinite(value: str) -> None:
            raise ValueError(f"non-finite feature JSON: {value}")

        payload = json.loads(encoded, parse_constant=reject_nonfinite)
        if (
            isinstance(payload, dict)
            and payload.get("schema_version") == 1
            and payload.get("read_only") is True
            and payload.get("production_control_possible") is False
            and isinstance(payload.get("rows"), list)
        ):
            fields = len(payload["rows"])
            _write_feature_reuse_receipt(
                path, fields, validated_contract=True,
                feature_revision=feature_revision,
            )
            return fields
    except (OSError, ValueError, UnicodeError):
        pass
    return None


def _publish_feature_inventory_snapshot(
    root: Path, output: Path, *, snapshot: InventorySnapshot,
    public_status: dict[str, object], feature_revision: str | None,
    source_metadata_sha256: str, prefer_shards: bool = True,
    expected_source_observation_root: str | None = None,
    factored: bool = False,
) -> dict[str, object]:
    """Canonical incremental publisher; legacy full export is explicit only."""
    stages: dict[str, float] = {}
    inventory_timing: dict[str, float] = {}
    projection_cache: dict[str, object] = {"state": "full_build"}
    source_verified_at_utc = (
        snapshot.verified_features.verified_at_utc if snapshot.verified_features is not None else None
    )
    result = None
    if prefer_shards:
        from stockagent.live.data_monitor_feature_shards import publish_feature_shards

        started = time.perf_counter()
        try:
            result = publish_feature_shards(
                root, output, snapshot=snapshot, monitor_status=public_status,
                expected_source_observation_root=expected_source_observation_root,
                factored=factored,
            )
            projection_cache = {
                "state": "published", "schema_version": 2 if factored else 1,
                "reused_datasets": result.reused_datasets,
                "rebuilt_datasets": result.rebuilt_datasets,
                "object_recovery": "object_recovery_total" in result.timing_ms,
                "reuse_observation": result.reuse_observation,
            }
            inventory_timing.update(result.timing_ms)
        except SourceRevisionChanged:
            raise
        except (OSError, ValueError, TypeError, UnicodeError, sqlite3.Error) as exc:
            raise FeatureProjectionUnavailable(
                f'incremental projection needs repair: {type(exc).__name__}: {exc}') from exc
        stages["shard_attempt"] = round((time.perf_counter() - started) * 1_000, 3)
    if result is not None:
        fields = result.fields
        source_root = result.source_observation_root
        preview, source_pages = result.preview, result.source_pages
        snapshot.payload = None
        snapshot.selected = None
        snapshot.verified_features = None
        snapshot.previous_payload = None
        snapshot.changed_paths = None
    else:
        started = time.perf_counter()
        raw = build_feature_inventory(root, snapshot=snapshot, timing_ms=inventory_timing)
        require_coherent_feature_source(raw, expected_source_observation_root)
        if source_verified_at_utc is None:
            source_verified_at_utc = datetime.now(UTC).isoformat()
        source_root = raw.get("source_observation_root")
        snapshot.payload = None
        snapshot.selected = None
        snapshot.verified_features = None
        stages["footer_projection"] = round((time.perf_counter() - started) * 1_000, 3)
        started = time.perf_counter()
        public = build_data_monitor_feature_inventory(root, monitor_status=public_status, inventory=raw)
        del raw
        stages["public_projection"] = round((time.perf_counter() - started) * 1_000, 3)
        if (
            public.get("schema_version") != 1 or public.get("read_only") is not True
            or public.get("production_control_possible") is not False
            or not isinstance(public.get("rows"), list)
        ):
            raise ValueError("data-monitor feature projection violates public contract")
        started = time.perf_counter()
        preview, source_pages = feature_page_projections(public)
        stages["preview"] = round((time.perf_counter() - started) * 1_000, 3)
        started = time.perf_counter()
        _atomic_json(output, public, compact=True, strict_json=True, sort_keys=False)
        fields = len(public["rows"])
        stages["atomic_write"] = round((time.perf_counter() - started) * 1_000, 3)
        del public
    started = time.perf_counter()
    _write_feature_reuse_receipt(
        output, fields, validated_contract=True, feature_revision=feature_revision,
        source_metadata_sha256=source_metadata_sha256, source_observation_root=source_root,
        source_verified_at_utc=source_verified_at_utc,
        preview=preview, source_pages=source_pages,
    )
    stages["receipt"] = round((time.perf_counter() - started) * 1_000, 3)
    return {"fields": fields, "source_observation_root": source_root,
            "source_verified_at_utc": source_verified_at_utc, "stages_ms": stages,
            "inventory_timing_ms": inventory_timing, "projection_cache": projection_cache}


def publish_feature_inventory_snapshot(
    root: Path, output: Path, *, snapshot: InventorySnapshot,
    public_status: dict[str, object], feature_revision: str | None,
    source_metadata_sha256: str, prefer_shards: bool = True,
    expected_source_observation_root: str | None = None,
    factored: bool = False,
) -> dict[str, object]:
    """Serialize source+receipt publication, not HTTP visitors or providers.

    Another local publisher must not replace JSON between our rename and
    receipt digest/binding. Both cache and full fallback share this one lock.
    Kernel lock ownership ends on process death; no stale PID lock survives.
    """
    output.parent.mkdir(parents=True, exist_ok=True)
    lock_path = output.with_name(f".{output.name}.publication.lock")
    descriptor = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "a+b") as handle:
        source_stat = os.fstat(handle.fileno())
        import stat
        if (
            not stat.S_ISREG(source_stat.st_mode) or source_stat.st_uid != os.geteuid()
            or source_stat.st_mode & 0o022 or source_stat.st_nlink != 1
        ):
            raise ValueError("untrusted feature publication lock")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            return _publish_feature_inventory_snapshot(
                root, output, snapshot=snapshot, public_status=public_status,
                feature_revision=feature_revision, source_metadata_sha256=source_metadata_sha256,
                prefer_shards=prefer_shards,
                expected_source_observation_root=expected_source_observation_root,
                factored=factored,
            )
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _retained_complement_ack(ack, inventory):
    """Coalesce only source journal GC. The current inventory is already durable.

    Source ACKs commit on a different connection and invalidate the complement
    owner's exact row-delta status even if no task changed. Drain on a quiet
    snapshot or at one configured dispatch cycle of *unacknowledged* events.
    A busy, failed or lost ACK never advances the source consumer watermark.
    """
    if ack['owner'] != 'complement':
        return None
    try:
        events = inventory['collection']['finmind_events']['complement']
        if events['state'] != 'incremental':
            return None
        pending = events['tasks']['ack_pending_events']
        delta = events['tasks']['journal_rows']
        cutoff = ack['source']['cutoff']
        if (type(cutoff) is not int or type(pending) is not int or type(delta) is not int
                or not 0 <= pending <= cutoff or not 0 <= delta <= cutoff):
            return None
        if pending == 0:
            return {'state': 'acknowledged', 'cutoff': cutoff, 'pruned_events': 0,
                    'request_skipped': True}
        if not delta:
            return None
        config = json.loads((REPO_ROOT / 'configs/finmind_json_pipeline.json').read_bytes())
        batch = config['max_requests_per_cycle']
        if (config['schema_version'] != 1 or config['enabled'] is not True
                or type(batch) is not int or pending >= batch):
            return None
        return {'state': 'retained', 'reason': 'complement_batch_until_quiet_or_cycle',
                'pending_events': pending, 'flush_at_events': batch,
                'acknowledged_cutoff': cutoff - pending, 'snapshot_cutoff': cutoff}
    except (OSError, KeyError, TypeError, ValueError):
        return None


def _catalog_snapshot(public_status_output, *, name, builder, observed, audit_seconds, timing_sink=None, **kwargs):
    cache_path = public_status_output.with_name(name + "_inventory_cache.json")
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(cache_path.with_suffix(".lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "a+b") as handle:
        # Both maintenance and normal publication use the same cache owner.
        # Serialize the read/build/write transaction so neither loses progress.
        lock_started = time.perf_counter()
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        locked_at = time.perf_counter()
        if timing_sink is not None:
            timing_sink["lock_wait"] = round((locked_at - lock_started) * 1000, 3)
        sql_cache = name == "bar" and os.environ.get("STOCKAGENT_BAR_CACHE_FORMAT") == "sqlite_v1"
        if name == "bar" and not sql_cache and cache_path.exists():
            from stockagent.live.incremental_kv_cache import FORMAT
            with cache_path.open("rb") as stream:
                sql_cache = FORMAT.encode() in stream.read(160)
        if sql_cache:
            from stockagent.live.incremental_kv_cache import IncrementalCache
            with IncrementalCache(cache_path, ("sources", "dates", "date_groups", "date_chunks")) as cache:
                previous = cache.read()
                cache_read_at = time.perf_counter()
                queue_acks=[]
                inventory, current = builder(REPO_ROOT, previous=previous, now=observed,
                                             audit_seconds=audit_seconds,queue_acks=queue_acks, **kwargs)
                built_at = time.perf_counter()
                cache.publish(current)
                published_at = time.perf_counter()
                if queue_acks:
                    from stockagent.live.source_event_index import SourceFrame
                    endpoint=os.environ.get('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET')
                    results={}
                    for ack in queue_acks:
                        retained = _retained_complement_ack(ack, inventory)
                        if retained is not None:
                            results[ack['owner']] = retained
                            continue
                        try:
                            results[ack['owner']]=SourceFrame.request(REPO_ROOT,endpoint,{'op':'finmind_ack',**ack})['ack']
                        except (OSError,ValueError,KeyError) as error:results[ack['owner']]={'state':'retained','reason':str(error)}
                    inventory['collection']['finmind_queue_ack']=results
                if timing_sink is not None:
                    timing_sink.update(
                        cache_read=round((cache_read_at - locked_at) * 1000, 3),
                        build=round((built_at - cache_read_at) * 1000, 3),
                        compare_and_publish=round((published_at - built_at) * 1000, 3),
                        queue_ack=round((time.perf_counter() - published_at) * 1000, 3),
                    )
                return inventory
        try:
            previous = private_json.loads(cache_path.read_bytes())
            if not isinstance(previous, dict):
                previous = {}
        except (OSError, ValueError):
            previous = {}
        cache_read_at = time.perf_counter()
        inventory, current = builder(REPO_ROOT, previous=previous, now=observed,
                                     audit_seconds=audit_seconds, **kwargs)
        built_at = time.perf_counter()
        if current != previous:
            _atomic_json(cache_path, current, compact=True, private_compact=name == "bar")
        if timing_sink is not None:
            timing_sink.update(cache_read=round((cache_read_at - locked_at) * 1000, 3),
                               build=round((built_at - cache_read_at) * 1000, 3),
                               compare_and_publish=round((time.perf_counter() - built_at) * 1000, 3))
        return inventory


def _shioaji_projection(public_status_output, *, observed, timing):
    """Only the regular producer owns this rebuildable scalar receipt cache."""
    path = public_status_output.with_name("shioaji_worker_receipts.v1.json")
    def digest(rows):
        body = json.dumps(rows, separators=(",", ":"), sort_keys=True).encode()
        return hashlib.sha256(body).hexdigest()
    old = {}
    try:
        envelope = json.loads(path.read_bytes())
        if isinstance(envelope, dict) and isinstance(envelope.get("rows"), dict):
            if digest(envelope["rows"]) == envelope.get("digest"):
                old = envelope["rows"]
    except (OSError, ValueError, RecursionError):
        pass
    current = {}
    result = build_shioaji_public_status(REPO_ROOT, now=observed, timing_ms=timing,
                                         worker_cache=(old, current))
    if current != old:
        try:
            _atomic_json(path, {"rows": current, "digest": digest(current)}, compact=True)
        except OSError:
            pass  # A cache write must not block a valid public projection.
    return result


def _tick_inventory_snapshot(public_status_output, *, observed, audit_seconds, timing_sink=None):
    return _catalog_snapshot(public_status_output, name="tick", builder=build_tick_inventory,
                             observed=observed, audit_seconds=audit_seconds, timing_sink=timing_sink)


def _overlap_inventory_reads(observed, *, retained, settings):
    """Only an explicitly enabled, bounded experiment may overlap real reads."""
    if retained or settings.get("STOCKAGENT_MONITOR_AUX_READS") != "overlap_v1":
        return False
    try:
        start = datetime.fromisoformat(settings["STOCKAGENT_MONITOR_AUX_FROM"])
        end = datetime.fromisoformat(settings["STOCKAGENT_MONITOR_AUX_UNTIL"])
        return start <= observed < end and 0 < (end - start).total_seconds() <= 3600
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _public_inventory_inputs(shioaji, tick, bar, *, overlap):
    """The authenticated bar frame stays on its owner; other readers own separate caches."""
    def timed(read):
        started = time.perf_counter()
        value = read()
        return value, round((time.perf_counter() - started) * 1000, 3)
    if not overlap:
        return timed(shioaji), timed(tick), timed(bar)
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="monitor-local-read") as pool:
        shioaji_result = pool.submit(timed, shioaji)
        tick_result = pool.submit(timed, tick)
        bar_result = timed(bar)
        return shioaji_result.result(), tick_result.result(), bar_result


def _bar_dates_committed(inventory):
    """Do not prune auxiliary source history needed by a rolled-back provider."""
    collection = inventory.get("collection", {}) if isinstance(inventory, dict) else {}
    if "finmind_events" not in collection:
        return True  # The legacy bar path does not consume these auxiliary scopes.
    providers = collection["finmind_events"]
    return all(providers.get(owner, {}).get("state") == "incremental"
               for owner in ("sponsor", "complement"))


def _rejected_observer_context(database):
    """Advisory state immediately after a failed read, never a fresh source proof."""
    from contextlib import closing
    try:
        with closing(sqlite3.connect(database.absolute().as_uri()+"?mode=ro",uri=True,timeout=.1)) as conn:
            row=conn.execute("SELECT body,sha256 FROM source_head WHERE id=1").fetchone()
        if not row or not isinstance(row[0],bytes) or len(row[0])>32*1024 or hashlib.sha256(row[0]).hexdigest()!=row[1]:
            return {"state":"unverified","fresh":False}
        value=private_json.loads(row[0])
        reason=value.get("reason")
        known={None,"enrolling","source opened during process qualification; retry barrier",
               "source changed during identity validation","observer stopped; kernel queue continuity lost",
               "source shared writable mapping requires a new canonical artifact identity"}
        return {"state":"head_observed_after_rejection","fresh":False,"seen_at_ns":time.time_ns(),
                "epoch":value["epoch"],"head_marked_valid":value.get("valid") is True,
                "reason":reason if reason in known else "other rejection"}
    except (OSError,sqlite3.Error,ValueError,TypeError,KeyError):
        return {"state":"unverified","fresh":False}


def _retain_registered_sources(current, previous, *, state):
    old_progress = previous.get("record_inventory_progress") or {}
    last_verified = old_progress.get("last_verified_snapshot_at_utc")
    if not last_verified and not str(old_progress.get("state") or "").startswith("retained_"):
        last_verified = previous.get("generated_at_utc")
    missing = 0
    if state == "retained_observer_unavailable" and last_verified:
        previous_ids = {row["id"] for row in previous.get("sources", []) if isinstance(row, dict) and row.get("id")}
        current_ids = {row["id"] for row in current.get("sources", []) if isinstance(row, dict) and row.get("id")}
        missing = len(previous_ids - current_ids)
        if missing:
            # A partial boot projection cannot retire registered rows. Keep
            # the coherent old generation and its clock until we can read the
            # authoritative registry again. Service clocks are published separately.
            current = {**previous, "bar_inventory": current.get("bar_inventory")}
    current["record_inventory_progress"] = {
        **(current.get("record_inventory_progress") or {}),
        "state": state,
        "last_verified_snapshot_at_utc": last_verified,
    }
    if missing:
        current["record_inventory_progress"]["registry_missing_from_attempt"] = missing
    return current


def _bar_publication_evidence(inventory, frame, *, retained_state=None):
    """An updated outer status timestamp never refreshes a retained census."""
    collection = (inventory or {}).get("collection", {})
    if retained_state is not None:
        state = retained_state
    elif not _bar_dates_committed(inventory) or collection.get("source_errors", 0):
        state = "partial_source"
    else:
        state = "verified" if frame is not None else "unfenced"
    return {
        "state": state,
        "fresh": state == "verified",
        "catalog_observed_at_utc": (inventory or {}).get("observed_at_utc"),
        "catalog_revision": (inventory or {}).get("revision"),
        "source_epoch": frame.head["epoch"] if frame is not None else None,
        "source_sequence": frame.head["sequence"] if frame is not None else None,
        "source_observed_at_ns": frame.head["observed_at_ns"] if frame is not None else None,
        "minute_source_counters": collection.get("finmind_events", {}),
        "date_column_reads": collection.get("date_column_reads"),
        "source_errors": collection.get("source_errors"),
    }


def _sample_refresh_owners(output: Path, observed: datetime) -> dict:
    # The background producer can wait longer than a browser request. A recent
    # original owner sample can bridge one slow minute without renewing its clock.
    services = _refresh_service_states(snapshot_path=output, now=observed, systemd_timeout=10.0)
    sources = {state.get("evidence_source") for state in services.values()}
    if "systemd_live" in sources:
        _atomic_json(output, {"schema_version": 1, "generated_at_utc": observed.isoformat(), "services": services})
    elif "systemd_snapshot" not in sources:
        return {}
    return services


def main() -> int:
    started = time.perf_counter()
    cpu_started = time.process_time()
    args = parse_args()
    output = args.output if args.output.is_absolute() else REPO_ROOT / args.output
    public_status_output = (
        args.public_status_output
        if args.public_status_output.is_absolute()
        else REPO_ROOT / args.public_status_output
    )
    feature_inventory_output = (
        args.feature_inventory_output
        if args.feature_inventory_output.is_absolute()
        else REPO_ROOT / args.feature_inventory_output
    )
    observed = datetime.now(UTC)
    if getattr(args, "tick_audit_only", False):
        inventory = _tick_inventory_snapshot(public_status_output, observed=observed,
                                              audit_seconds=args.tick_audit_seconds)
        print(json.dumps({"tick_audit": inventory["collection"], "revision": inventory["revision"],
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0 if inventory["collection"]["source_errors"] == 0 else 1
    if getattr(args, "bar_audit_only", False):
        # Maintenance only advances private date evidence. The canonical
        # publisher supplies fresh record counts; do not rebuild its 184 MB
        # inventory merely to discard this audit's public projection.
        record_inventory = {"datasets": {}}
        audit_snapshot = None
        socket_path = os.environ.get("STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET")
        if socket_path:
            from stockagent.live.source_event_index import SourceFrame
            audit_snapshot = InventorySnapshot(REPO_ROOT)
            audit_snapshot.source_frame = SourceFrame.live(REPO_ROOT, socket_path)
            audit_snapshot.selected = audit_snapshot.source_frame.selected
        inventory = _catalog_snapshot(public_status_output, name="bar", builder=build_bar_inventory,
            observed=observed, audit_seconds=args.bar_audit_seconds, record_inventory=record_inventory,
            inventory_snapshot=audit_snapshot, advance_date_groups=False)
        if audit_snapshot is not None:
            audit_snapshot.source_frame.close()
        print(json.dumps({"bar_audit": inventory["collection"], "revision": inventory["revision"],
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0 if inventory["collection"]["source_errors"] == 0 else 1
    services = _sample_refresh_owners(output, observed)
    if not services:
        print("[data-refresh-status] systemd properties unavailable", file=sys.stderr)
        return 1
    services_elapsed = time.perf_counter() - started
    inventory_snapshot = InventorySnapshot(REPO_ROOT)
    from stockagent.data.partitioned_parquet import ParquetSourceReferenceChanged
    from stockagent.live.source_event_index import SourceProofUnavailable
    retained = None
    retained_state = None
    retained_reason = None
    rejection_context = None
    try:
        record_inventory = build_record_inventory(
            REPO_ROOT, refresh=True, snapshot=inventory_snapshot, incremental_store=True,
            incremental_metadata=True, incremental_stats=True, incremental_schemas=True,
            incremental_headers=os.environ.get('STOCKAGENT_MONITOR_RECORD_EVENTS')=='1',
            capture_features=True, observer_deadline_seconds=20.0, max_footer_refresh_seconds=8.0,
        )
    except (SourceProofUnavailable, ParquetSourceReferenceChanged) as error:
        # A committed working head can advance while the broad inventory runs.
        # Keep its last verified counts and publish independent owner receipts.
        # The early return leaves the raced observer frame unacknowledged.
        retained_state = ("retained_source_head_advanced" if isinstance(error, ParquetSourceReferenceChanged)
                          else "retained_observer_unavailable")
        retained_reason = str(error)[:240]
        if retained_state=="retained_observer_unavailable":
            rejection_context=_rejected_observer_context(REPO_ROOT/"artifacts/live/data_monitor/source_events.sqlite3")
        if inventory_snapshot.source_frame is not None:
            inventory_snapshot.source_frame.close()
        inventory_snapshot = InventorySnapshot(REPO_ROOT)
        try:
            retained = private_json.loads(public_status_output.read_bytes())
        except (OSError, ValueError):
            retained = {}
        if not isinstance(retained, dict):
            retained = {}
        previous_inventory = retained.get("record_inventory_progress") or {}
        record_inventory = {
            "datasets": {
                row["id"].removeprefix("inventory:"): row["record_stats"]
                for row in retained.get("sources", [])
                if isinstance(row, dict) and row.get("id", "").startswith("inventory:")
                and isinstance(row.get("record_stats"), dict)
            },
            "cached_files": previous_inventory.get("cached_files", 0),
            "refreshed_files": 0,
        }
    inventory_elapsed = time.perf_counter() - started - services_elapsed
    public_status_timing_ms: dict[str, float] = {}
    shioaji_timing_ms: dict[str, float] = {}
    tick_timing_ms: dict[str, float] = {}
    bar_timing_ms: dict[str, float] = {}
    overlap = _overlap_inventory_reads(observed, retained=retained is not None, settings=os.environ)
    aux_started = time.perf_counter()
    (
        (shioaji_status, public_status_timing_ms["shioaji_build"]),
        (tick_inventory, public_status_timing_ms["tick_inventory"]),
        (bar_inventory, public_status_timing_ms["bar_inventory"]),
    ) = _public_inventory_inputs(
        lambda: _shioaji_projection(public_status_output, observed=observed, timing=shioaji_timing_ms),
        lambda: retained.get("tick_inventory") if retained is not None else _tick_inventory_snapshot(
            public_status_output, observed=observed, audit_seconds=getattr(args, "tick_audit_seconds", 2.),
            timing_sink=tick_timing_ms),
        lambda: retained.get("bar_inventory") if retained is not None else _catalog_snapshot(
            public_status_output, name="bar", builder=build_bar_inventory, observed=datetime.now(UTC),
            audit_seconds=getattr(args, "bar_audit_seconds", 2.),record_inventory=record_inventory,
            inventory_snapshot=inventory_snapshot, timing_sink=bar_timing_ms), overlap=overlap,
    )
    public_status_timing_ms["independent_reads_wall"] = round((time.perf_counter() - aux_started) * 1000, 3)
    public_status_timing_ms.update({
        f"shioaji.{key}": value for key, value in shioaji_timing_ms.items()
    })
    public_status_timing_ms.update({f"tick.{key}": value for key, value in tick_timing_ms.items()})
    public_status_timing_ms.update({f"bar.{key}": value for key, value in bar_timing_ms.items()})
    bar_evidence = _bar_publication_evidence(bar_inventory, inventory_snapshot.source_frame,
                                             retained_state=retained_state)
    if isinstance(bar_inventory, dict):
        bar_inventory = {
            **bar_inventory, "collection": {
                **bar_inventory.get("collection", {}),
                "freshness": {name: bar_evidence[name] for name in
                              ("state", "fresh", "catalog_observed_at_utc",
                               "source_sequence", "source_observed_at_ns")},
            },
        }
    from stockagent.live.taifex_snapshot_cache import prime as prime_taifex_snapshots
    prime_taifex_snapshots(REPO_ROOT)
    public_status = build_data_monitor_public_status(
        REPO_ROOT,
        # The file census can take minutes while provider receipts keep
        # advancing. Estimate acquisition from the projection clock.
        now=datetime.now(UTC),
        refresh_services=services,
        shioaji_status=shioaji_status,
        record_inventory=record_inventory,
        tick_inventory=tick_inventory,
        bar_inventory=bar_inventory,
        tej_catalog_snapshot=public_status_output.with_name("tej_catalog_snapshot.json"),
        finlab_receipts=inventory_snapshot.finlab_receipts,
        timing_ms=public_status_timing_ms,
    )
    if retained is not None:
        public_status = _retain_registered_sources(public_status, retained, state=retained_state)
    if isinstance(public_status.get("summary"), dict):
        public_status["summary"]["current_work"] = _current_work(REPO_ROOT, now=datetime.now(UTC))
        try:
            public_status["summary"]["automation_schedule"] = _automation_schedule(now=datetime.now(UTC))
            public_status["summary"]["automation_schedule"]["continuous"] = _continuous_acquisition(REPO_ROOT, datetime.now(UTC))
            public_status["summary"]["automation_schedule"]["paper_replay"] = _paper_replay_summary(REPO_ROOT, datetime.now(UTC))
            public_status["summary"]["automation_schedule"]["paper_last"] = _paper_last_summary(REPO_ROOT, datetime.now(UTC))
            public_status["summary"]["automation_schedule"]["paper_inputs"] = _paper_missing_summary(REPO_ROOT, datetime.now(UTC))
            public_status["summary"]["automation_schedule"]["inference"] = _inference_summary(
                REPO_ROOT, datetime.now(UTC))
        except Exception:
            # Public monitoring must keep the other independent observations usable.
            public_status["summary"]["automation_schedule"] = {"version": 1, "unavailable": True}
        try:
            public_status["summary"]["storage_preview"] = _storage_preview(REPO_ROOT, now=datetime.now(UTC))
        except Exception as exc:
            # A failed optional preview must not interrupt data collection. The
            # browser falls back to its existing bounded storage endpoint.
            public_status["summary"]["storage_preview"] = {"version": 1, "unavailable": True}
            print(json.dumps({"event": "data_monitor_storage_preview_failed", "error": type(exc).__name__}), flush=True)
    # This snapshot is rebuilt and read every 30 seconds.  Compact encoding
    # lowers both atomic-write traffic and the request-path read without
    # changing any public fields; the small service-state receipt remains
    # indented for operator inspection.
    _atomic_json(public_status_output, public_status, compact=True)
    # Stamp the actual owner return, not the later service-trend journal line.
    publication_clocks = {"contract":"data_monitor_atomic_publication_v1",
                          "public_status_replaced_ns":time.time_ns(),
                          "public_summary_replaced_ns":None,"source_ack_completed_ns":None}
    try:
        if (
            shioaji_status.get("read_only") is not True
            or shioaji_status.get("simulation_only") is not True
            or shioaji_status.get("production_order_possible") is not False
        ):
            raise ValueError("Shioaji status violates read-only public contract")
        _atomic_json(
            public_status_output.with_name("shioaji_status.json"),
            shioaji_status, compact=True, strict_json=True,
        )
    except (OSError, ValueError) as exc:
        # The gateway retains its bounded direct-read fallback if projection
        # publication fails. Do not turn this optional projection into a
        # false claim that the source acquisition itself failed.
        print(json.dumps({
            "event": "shioaji_status_projection_failed",
            "error": type(exc).__name__,
        }), flush=True)
    try:
        _write_public_summary_snapshot(public_status_output, public_status)
        publication_clocks["public_summary_replaced_ns"]=time.time_ns()
    except (OSError, ValueError) as exc:
        # The full status remains authoritative. The gateway falls back to it
        # if this optional latency projection is missing or mismatched.
        print(json.dumps({
            "event": "data_monitor_summary_projection_failed",
            "error": type(exc).__name__,
        }), flush=True)
    public_elapsed = time.perf_counter() - started - services_elapsed
    if retained is not None:
        print(json.dumps({"event": "provider_progress_refreshed_inventory_retained",
                          "public_aux_read_policy":"retained_inventory_serial",
                          "publication_clocks":publication_clocks,
                          "inventory_state": retained_state,
                          "registry_missing_from_attempt": public_status["record_inventory_progress"].get(
                              "registry_missing_from_attempt", 0),
                          "source_barrier_diagnostic":rejection_context,
                          "reason": retained_reason,
                          "observed_at_utc": observed.isoformat(),
                          "bar_publication": bar_evidence,
                          "elapsed_seconds": round(time.perf_counter() - started, 3)}), flush=True)
        return 0
    feature_revision = record_inventory.get("feature_revision")
    source_metadata_sha256 = feature_source_metadata_sha256(
        public_status, record_inventory["datasets"],
    )
    feature_stage_started = time.perf_counter()
    inventory_source_root = record_inventory.get("source_observation_root")
    factored_features = os.environ.get('STOCKAGENT_FEATURE_PUBLICATION_FORMAT') == 'sqlite_v2'
    feature_count = _current_feature_snapshot(
        feature_inventory_output, feature_revision=feature_revision,
        source_metadata_sha256=source_metadata_sha256,
        source_observation_root=inventory_source_root,
    ) if (
        isinstance(inventory_source_root, str)
        and record_inventory.get("source_observation_matches_cache") is True
    ) else None
    feature_stages_ms = {
        "reuse_check": round((time.perf_counter() - feature_stage_started) * 1_000, 3),
    }
    if feature_count is not None and factored_features:
        from stockagent.live.data_monitor_feature_projection import load_feature_projection
        try:
            index = load_feature_projection(feature_inventory_output)
            if index is None:
                feature_count = None  # Explicit one-time format adoption.
            else:
                with index._view():
                    pass
        except (OSError, ValueError, sqlite3.Error):
            feature_count = None
    feature_reused = feature_count is not None
    feature_verified_during_record = inventory_snapshot.verified_features is not None
    feature_verified_at_utc = None
    feature_source_root = inventory_source_root if feature_reused else None
    feature_inventory_timing_ms: dict[str, float] = {}
    feature_projection_cache: dict[str, object] = {"state": "whole_snapshot_reused"}
    if feature_count is None:
        try:
            if (
                not isinstance(inventory_source_root, str)
                or record_inventory.get("source_observation_matches_cache") is not True
            ):
                raise SourceRevisionChanged("record inventory contains unrefreshed source identities")
            publication = publish_feature_inventory_snapshot(
                REPO_ROOT, feature_inventory_output, snapshot=inventory_snapshot,
                public_status=public_status, feature_revision=feature_revision,
                source_metadata_sha256=source_metadata_sha256,
                expected_source_observation_root=inventory_source_root,
                factored=factored_features,
            )
        except (SourceRevisionChanged, FeatureProjectionUnavailable) as exc:
            # Keep the last independently validated projection. The next
            # supervised cycle refreshes changed footers; HTTP readers retain
            # that projection's actual generation time rather than a new stamp.
            feature_count = _current_feature_snapshot(
                feature_inventory_output, allow_stale_dependencies=True,
            )
            feature_projection_cache = {
                "state": "deferred_projection_repair" if isinstance(exc, FeatureProjectionUnavailable) else "deferred_source_revision",
                "reason": str(exc),
            }
        else:
            feature_count = publication["fields"]
            feature_source_root = publication["source_observation_root"]
            feature_verified_at_utc = publication["source_verified_at_utc"]
            feature_stages_ms.update(publication["stages_ms"])
            feature_inventory_timing_ms.update(publication["inventory_timing_ms"])
            feature_projection_cache = publication["projection_cache"]
    feature_elapsed = time.perf_counter() - started - services_elapsed - public_elapsed
    source_ack_started = time.perf_counter()
    source_event_consumers = None
    if inventory_snapshot.source_frame is not None:
        dates_committed = _bar_dates_committed(bar_inventory)
        names = ['dates'] if dates_committed else []
        if record_inventory.get('source_observation_matches_cache') is True:
            names.append('record')
        if feature_projection_cache.get('reuse_observation', {}).get('source_events_consumed') is True:
            names.append('features')
        try:
            from stockagent.live.source_event_consumers import acknowledge
            source_event_consumers = (acknowledge(inventory_snapshot.source_frame, names)
                                      if names else {'state': 'retained', 'consumers': []})
            if not dates_committed:
                source_event_consumers["dates_ack_deferred"] = "provider_projection_not_committed"
        except (OSError, ValueError, sqlite3.Error) as error:
            source_event_consumers = {'state': 'retained', 'reason': str(error)}
    source_ack_elapsed = time.perf_counter() - source_ack_started
    if isinstance(source_event_consumers,dict) and source_event_consumers.get("state")=="acknowledged":
        publication_clocks["source_ack_completed_ns"]=time.time_ns()
    # Reuse this supervised, every-30-second worker instead of installing one
    # more polling daemon. The tracker checks its durable due time before doing
    # any systemd query, and measurement failure cannot invalidate data status.
    sample_lines = []
    try:
        from scripts.track_service_runtime_trends import (
            runtime_sample_journal_lines, sample_service_runtime,
        )

        sample = sample_service_runtime(
            REPO_ROOT / "artifacts/live/data_monitor/all_service_runtime_baseline.json"
        )
        if sample is not None:
            sample_lines = runtime_sample_journal_lines(sample)
    except Exception as exc:
        print(
            json.dumps({
                "event": "all_service_runtime_sample_failed",
                "error_type": type(exc).__name__,
            }),
            flush=True,
        )
    trend_elapsed = time.perf_counter() - started - services_elapsed - public_elapsed - feature_elapsed - source_ack_elapsed
    total_elapsed = time.perf_counter() - started
    # Journal persistence/rotation owns retention; no new unbounded log store.
    # These stages are disjoint. public_s below retains its older inclusive
    # meaning for existing operators, while this receipt supports comparisons.
    print(json.dumps({
        "event": "data_monitor_timing", "schema_version": 1,
        "publication_clocks":publication_clocks,
        "observed_at_utc": observed.isoformat(),
        "bar_publication": bar_evidence,
        "source_observer_transport": getattr(inventory_snapshot.source_frame, "transport_metrics", None),
        "dependency_import_observation": _SHARED_IMPORT_OBSERVATION,
        "total_ms": round(total_elapsed * 1_000, 3),
        "cpu_ms": round((time.process_time() - cpu_started) * 1_000, 3),
        "cpu_clock": "process_time_excludes_subprocesses",
        "stages_ms": {
            "services": round(services_elapsed * 1_000, 3),
            "inventory": round(inventory_elapsed * 1_000, 3),
            "public_projection": round((public_elapsed - inventory_elapsed) * 1_000, 3),
            "feature_projection": round(feature_elapsed * 1_000, 3),
            "source_event_ack": round(source_ack_elapsed * 1_000, 3),
            "service_trend": round(trend_elapsed * 1_000, 3),
        },
        "inventory_stages_ms": record_inventory.get("timing_ms", {}),
        "inventory_cache_encoding": record_inventory.get("cache_encoding_observation"),
        "inventory_cache_payload_reused": record_inventory.get("cache_payload_reused"),
        "inventory_mapping_validation_types": record_inventory.get("mapping_validation_types"),
        "inventory_source_observation_root": record_inventory.get("source_observation_root"),
        "inventory_feature_revision": record_inventory.get("feature_revision"),
        "inventory_fast_index_hit": bool(record_inventory.get("fast_index_hit")),
        "inventory_preflight": record_inventory.get("preflight_observation"),
        "public_projection_stages_ms": public_status_timing_ms,
        "public_aux_read_policy":"overlap_v1" if overlap else "serial",
        "finlab_receipt_projection": ({"qualified_entries":len(inventory_snapshot.finlab_receipts.entries),
            "reused":inventory_snapshot.finlab_receipts.hits,"source_reads_required":inventory_snapshot.finlab_receipts.misses}
            if inventory_snapshot.finlab_receipts is not None else None),
        "feature_inventory_stages_ms": feature_inventory_timing_ms,
        "feature_stages_ms": feature_stages_ms,
        "feature_reused": feature_reused,
        "feature_projection_cache": feature_projection_cache,
        "source_event_consumers": source_event_consumers,
        "feature_source_observation": {
            "schema_version": 1,
            "matches_record": isinstance(inventory_source_root, str)
                and feature_source_root == inventory_source_root,
            "inventory_matches_cache": record_inventory.get("source_observation_matches_cache") is True,
            "verified_during_record": feature_verified_during_record,
            "verified_at_utc": feature_verified_at_utc,
        },
        "sources": len(public_status.get("sources") or ()),
        "features": feature_count,
        "cached_files": record_inventory["cached_files"],
        "refreshed_files": record_inventory["refreshed_files"],
        "changed_dataset_ids": record_inventory.get("changed_dataset_ids"),
        "identity_rechecked_files": record_inventory["identity_rechecked_files"],
        "identity_unbound_files": record_inventory["identity_unbound_files"],
    }, separators=(",", ":")), flush=True)
    print(
        f"[data-refresh-status] services={len(services)} output={output} "
        f"public_status={public_status_output} "
        f"sources={len(public_status.get('sources') or ())}",
        f"features={feature_count}",
        f"elapsed_s={total_elapsed:.3f} services_s={services_elapsed:.3f} "
        f"public_s={public_elapsed:.3f} "
        f"inventory_s={inventory_elapsed:.3f} "
        f"feature_s={feature_elapsed:.3f} trend_s={trend_elapsed:.3f}",
        flush=True,
    )
    for line in sample_lines:
        print(line, flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
