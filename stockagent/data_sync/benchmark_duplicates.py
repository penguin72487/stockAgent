"""Retire only fixed, content-identical work copies in Penguin's closed D benchmark workspace."""

from __future__ import annotations

import base64
from contextlib import closing, contextmanager
import fcntl
from functools import lru_cache
import json
import os
from pathlib import Path, PurePosixPath
import re
import select
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import time
import uuid

from stockagent.data_sync import artifact_discard, testing_disposition
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.remote_legacy_return import identity, real, signature

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = "stockagent.closed_d_measurement_duplicates.v1"
REPORTS = {
    "speed_samples.jsonl",
    "reported_metrics.csv",
    "evidence_manifest.json",
    "benchmark_receipts.csv",
    "speed_summary.csv",
    "evidence.pack.zip",
}

# Closed measurement outputs outside collection_full. The Windows codec
# restricts this same scope. Keep each original filename, timestamp and hash.
CLOSED_MEASUREMENT_REPORTS = frozenset({
    'round38/full_trial_2_candidate_original_view/evidence_manifest.json',
    'round61/selected_paths.jsonl', 'round61/candidate_paths.jsonl',
    'round78/full_trial_0_baseline/reported_metrics.csv',
    'round78/full_trial_0_baseline/evidence_manifest.json',
    'round89/fixed_plan.json', 'round142/fixed_plan.json',
    'round128/observation.json', 'round131/observation.json',
    'round142/full_trial_0_baseline/evidence_manifest.json',
    'round142/full_trial_0_baseline/benchmark_receipts.csv',
})


def collection_report(name):
    if name in CLOSED_MEASUREMENT_REPORTS:
        return True
    parts = PurePosixPath(name).parts
    return (len(parts) == 3 and re.fullmatch(r'round[1-9][0-9]{0,2}', parts[0]) is not None
            and parts[1] == 'collection_full' and parts[2] in REPORTS - {'evidence.pack.zip'}
            and '/'.join(parts) == name)


def compress_closed_report(state, policy, *, maximum, floor, session_factory, write_owner, guard):
    """Fund a cold write from the enrolled benchmark tree without changing any logical file."""
    from stockagent.data_sync import cold_tiers, packed_snapshots
    from stockagent.data_sync.desync_snapshots import sha256_file
    from stockagent.data_sync.materialized_cache import process_references_many
    from stockagent.data_sync.packed_object_placement import regular_document

    base = testing_disposition.D_WORKFLOW_TESTING_ROOT / 'benchmarks'
    receipt = state/'benchmark-report-capacity.json'

    def enroll(members, path):
        try:
            info = path.lstat()
        except FileNotFoundError:
            return
        if (stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size >= policy['minimum_object_bytes']
                and info.st_mtime <= time.time()-policy['stable_after_hours']*3600
                and path.resolve(strict=True) == path and info.st_dev == base.stat().st_dev):
            members.setdefault(path.relative_to(base).as_posix(),
                               {'bytes':info.st_size, 'inode':info.st_ino, 'mtime_ns':info.st_mtime_ns})

    try:
        ledger = regular_document(receipt, limit=2*1024**2)
        if ledger.get('contract') != CONTRACT+'.transparent_encoding.v1':
            raise SnapshotError('closed benchmark capacity journal differs')
    except FileNotFoundError:
        if not base.is_dir():
            return None
        if base.resolve(strict=True) != base or base.stat().st_dev != cold_tiers.AUTHORITY.stat().st_dev:
            raise SnapshotError('closed benchmark directory is outside enrolled D')
        members = {}
        for group in base.iterdir():
            if not re.fullmatch(r'round[1-9][0-9]{0,2}', group.name):
                continue
            folder = group/'collection_full'
            if not folder.is_dir() or folder.resolve(strict=True) != folder:
                continue
            for item in folder.iterdir():
                name = item.relative_to(base).as_posix()
                if not collection_report(name):
                    continue
                enroll(members, item)
        ledger = {'contract':CONTRACT+'.transparent_encoding.v1','members':members}
    scope = identity(sorted(CLOSED_MEASUREMENT_REPORTS))
    if ledger.get('additional_report_scope') != scope:
        if base.resolve(strict=True) != base or base.stat().st_dev != cold_tiers.AUTHORITY.stat().st_dev:
            raise SnapshotError('closed benchmark directory is outside enrolled D')
        for name in sorted(CLOSED_MEASUREMENT_REPORTS):
            enroll(ledger['members'], base/name)
        ledger['additional_report_scope'] = scope
        atomic_write_json(receipt, ledger)
    for name, member in sorted(ledger['members'].items(), key=lambda item:-item[1]['bytes']):
        if not collection_report(name):
            raise SnapshotError('closed benchmark journal contains an unknown path')
        if member.get('state') in {'verified','superseded','review'} or member.get('retry_after', 0) > time.time():
            continue
        size = member['bytes']
        if not 0 < size <= maximum:
            continue
        path = base/name
        try:
            info = path.lstat()
        except FileNotFoundError:
            info = None
        if (info is None or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or path.resolve(strict=True) != path or info.st_dev != cold_tiers.AUTHORITY.stat().st_dev
                or (info.st_size, info.st_ino, info.st_mtime_ns) != (size, member['inode'], member['mtime_ns'])):
            member['state'] = 'superseded'
            atomic_write_json(receipt, ledger)
            continue
        if process_references_many([path], inode_keys={(info.st_dev, info.st_ino)}):
            member['retry_after'] = time.time()+60
            atomic_write_json(receipt, ledger)
            continue
        with packed_snapshots._try_publication_lock(write_owner):
            guard()
            if shutil.disk_usage(base).free < floor + 2*((size + 65535)//65536*65536):
                return None
            if not member.get('sha256'):
                member['sha256'] = sha256_file(path)
                member['state'] = 'intent'
                atomic_write_json(receipt, ledger)
            try:
                proof, = cold_tiers.native_compress([{'path':name, 'sha256':member['sha256'], 'bytes':size,
                    'mtime_ns':member['mtime_ns']}], policy, capacity_floor_bytes=floor, session=session_factory(),
                    closed_benchmark=True)
            except (OSError, SnapshotError, subprocess.SubprocessError) as error:
                member.update(state='intent', retry_after=time.time()+300, error_type=type(error).__name__)
                atomic_write_json(receipt, ledger)
                return None
            after = path.lstat()
            if (proof.get('native_full_sha_verified') is not True or proof.get('sha256') != member['sha256']
                    or proof.get('bytes') != size or after.st_ino != info.st_ino or after.st_nlink != 1
                    or after.st_size != size or after.st_mtime_ns != info.st_mtime_ns):
                member.update(state='review', error_type='benchmark_readback_differs')
                atomic_write_json(receipt, ledger)
                return None
            saved = max(0, proof['before_allocated_bytes']-proof['after_allocated_bytes'])
            member.update(state='verified', saved=saved, proof=proof, observed_at_epoch=time.time())
            verified = [r for r in ledger['members'].values() if r.get('state') == 'verified']
            totals = {'benchmark_reports_verified':len(verified),
                      'benchmark_reclaimed_D_allocated_bytes':sum(r['saved'] for r in verified)}
            ledger.update(totals, observed_at_epoch=time.time())
            atomic_write_json(receipt, ledger)
            return {'benchmark_report_saved_bytes':saved, **totals}
    return None


def eligible(relative):
    if not isinstance(relative, str) or not re.fullmatch(
        r"round[1-9][0-9]*/[A-Za-z0-9_. /-]+", relative
    ):
        return False
    path = PurePosixPath(relative)
    if (
        path.as_posix() != relative
        or ".." in path.parts
        or any(part.endswith((".", " ")) for part in path.parts)
    ):
        return False
    if any(
        part.casefold() in {"inputs", "code", ".git", "transactions"}
        for part in path.parts
    ):
        return False
    return path.name in REPORTS or (
        path.parent.name == "evidence"
        and re.fullmatch(r"[a-f0-9]{64}\.gz", path.name) is not None
    )


def validate_plan(plan):
    if (
        not isinstance(plan, dict)
        or plan.get("contract") != CONTRACT
        or plan.get("identity_sha256")
        != identity({k: v for k, v in plan.items() if k != "identity_sha256"})
        or not isinstance(plan.get("targets"), list)
        or not plan["targets"]
    ):
        raise SnapshotError("invalid fixed D benchmark duplicate plan")
    targets, keeps, ids = set(), set(), set()
    for row in plan["targets"]:
        if (
            not isinstance(row, dict)
            or set(row)
            != {"target", "keep", "sha", "bytes", "ticks", "file_id", "signature"}
            or not eligible(row["target"])
            or not eligible(row["keep"])
            or not re.fullmatch(r"[0-9a-f]{64}", row["sha"])
            or not re.fullmatch(r"[0-9a-f]{8}:[0-9a-f]{16}", row["file_id"])
            or type(row["bytes"]) is not int
            or row["bytes"] <= 0
            or type(row["ticks"]) is not int
            or not isinstance(row["signature"], list)
            or len(row["signature"]) != 7
            or any(type(v) is not int for v in row["signature"])
            or row["signature"][2] != row["bytes"]
            or not stat.S_ISREG(row["signature"][5])
            or row["signature"][6] != 1
        ):
            raise SnapshotError("invalid bound benchmark file")
        key = row["target"].casefold()
        if key in targets or row["file_id"] in ids:
            raise SnapshotError("duplicate target name or physical file")
        targets.add(key)
        ids.add(row["file_id"])
        keeps.add(row["keep"].casefold())
    if targets & keeps:
        raise SnapshotError(
            "a retained benchmark original is also scheduled for deletion"
        )
    return plan


class NativeVerifierUnavailable(SnapshotError):
    """The previous native request has no complete acknowledgement."""


class NativeVerifierDisconnected(NativeVerifierUnavailable):
    pass


class NativeVerifierTimeout(NativeVerifierUnavailable):
    pass


def _response(proc, timeout=180, *, limit=8192):
    if not 8192 <= limit <= 2*1024**2:
        raise ValueError("invalid Windows response bound")
    pending = getattr(proc, '_stockagent_response_buffer', None)
    if pending is None:
        pending = bytearray()
        proc._stockagent_response_buffer = pending
    deadline = time.monotonic()+timeout
    start = 0
    while True:
        end = pending.find(b'\n', start)
        if 0 <= end < limit:
            break
        if len(pending) >= limit:
            raise SnapshotError("Windows verifier returned an oversized receipt")
        remaining = deadline-time.monotonic()
        if remaining <= 0 or not select.select([proc.stdout], [], [], remaining)[0]:
            raise NativeVerifierTimeout("Windows verifier timed out before a complete receipt")
        # The native stdout is an unbuffered pipe. Read available blocks and
        # keep later frames; readline() would read a byte at a time and its
        # partial frame could block indefinitely after the first readiness event.
        read = getattr(proc.stdout, 'read1', proc.stdout.read)
        start = len(pending)
        chunk = read(min(65536,limit-start))
        if not chunk:
            if pending:
                raise SnapshotError("Windows verifier returned an incomplete receipt")
            raise NativeVerifierDisconnected("Windows verifier closed before its receipt")
        pending.extend(chunk)
    encoded = pending[:end]
    del pending[:end+1]
    result = json.loads(encoded)
    if not isinstance(result, dict):
        raise SnapshotError("Windows verifier returned an invalid receipt")
    return result


def _send(proc, text):
    payload = memoryview(text.encode("utf-8") + b"\n")
    try:
        while payload:
            sent = proc.stdin.write(payload)
            if not sent:
                raise NativeVerifierDisconnected("Windows verifier accepted no request bytes")
            payload = payload[sent:]
        proc.stdin.flush()
    except BrokenPipeError as error:
        raise NativeVerifierDisconnected("Windows verifier closed during the request") from error


@lru_cache(maxsize=2)
def _native_protocol(personal_drive):
    # Keep the original Windows mover standalone. Reuse its exact exclusive source
    # and read-only destination handle implementations in the benchmark owner.
    mover = (ROOT / "scripts/retire_windows_download_archive.ps1").read_text()
    start, end = "Add-Type -TypeDefinition @'\n", "\n'@\nfunction Write-NewReceipt"
    if mover.count(start) != 1 or mover.count(end) != 1:
        raise SnapshotError("original pinned archive handle definitions changed")
    types = mover.split(start, 1)[1].split(end, 1)[0]
    if personal_drive:
        types += "\n" + (ROOT / "scripts/personal_drive_pinned_streams.cs").read_text()
    body = "$ErrorActionPreference='Stop'\n" + start + types + "\n'@\n"
    if personal_drive:
        source_check = (ROOT / "scripts/personal_drive_source_windows.py").read_bytes()
        body += "$stockAgentSourceCheck='" + base64.b64encode(source_check).decode('ascii') + "'\n"
    protocol = "retire_personal_drive_copy.ps1" if personal_drive else "retire_closed_benchmark_duplicate.ps1"
    body += (ROOT / "scripts" / protocol).read_text()
    return body


@contextmanager
def native_owner(*, personal_drive=False):
    from stockagent.data_sync.windows_cold_io import POWERSHELL, _windows_process_environment, retryable_interop_startup
    body = _native_protocol(personal_drive)
    # Transfer longer private protocol code through the same local pipe. Win32
    # limits CreateProcess arguments to 32,767 UTF-16 characters.
    bootstrap = ("$ErrorActionPreference='Stop';$b=[Convert]::FromBase64String([Console]::ReadLine());"
                 "& ([scriptblock]::Create([Text.Encoding]::UTF8.GetString($b)))")
    cmd = [
        POWERSHELL,
        "-NoLogo",
        "-NoProfile",
        "-NonInteractive",
        "-EncodedCommand",
        base64.b64encode((bootstrap if personal_drive else body).encode("utf-16-le")).decode(),
    ]
    retry_after = None
    for attempt in range(3):
        environment = _windows_process_environment(retry_after=retry_after)
        with (
            tempfile.TemporaryFile() as errors,
            subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=errors,
                env=environment,
                bufsize=0,
            ) as proc,
        ):
            try:
                try:
                    if personal_drive:
                        _send(proc,base64.b64encode(body.encode()).decode())
                    expected = {"state":"ready","protocol":"private-drive-streams-v4"} if personal_drive else {"state":"ready"}
                    if _response(proc, 90) != expected:
                        raise SnapshotError(
                            "Windows benchmark owner did not become ready"
                        )
                except (SnapshotError, TimeoutError, ValueError, BrokenPipeError) as exc:
                    errors.seek(0)
                    diagnostic = errors.read(4096)
                    if attempt < 2 and retryable_interop_startup(diagnostic):
                        retry_after = (environment or {}).get("WSL_INTEROP")
                        continue
                    safe = re.sub(
                        r"[A-Za-z0-9+/=]{48,}",
                        "<omitted>",
                        diagnostic.decode(errors="replace"),
                    )
                    raise SnapshotError(
                        f"Benchmark verifier startup failed (exit={proc.poll()}): {safe[:1200]}"
                    ) from exc
                # Never replay a submitted source operation after transport failure.
                yield proc
                return
            finally:
                proc.stdin.close()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)


def _record(db, row, phase, reason=None, allocation=None):
    with db:
        db.execute(
            "INSERT OR REPLACE INTO receipts VALUES (?,?,?,?,?)",
            (row["target"], phase, allocation, reason, time.time()),
        )


def _check_absent(row, base, db):
    prior = db.execute(
        "SELECT phase FROM receipts WHERE target=?", (row["target"],)
    ).fetchone()
    path = base / row["target"]
    try:
        path.lstat()
    except FileNotFoundError:
        real(
            path
        )  # An absent name under a redirected ancestor is not a completed removal.
    else:
        if prior and prior[0] in {"retired", "absent_after_intent"}:
            raise SnapshotError("a retired benchmark file reappeared")
        return False
    if not prior or prior[0] not in {"pending", "retired", "absent_after_intent"}:
        raise SnapshotError("a fixed source vanished before its retirement intent")
    if prior[0] == "pending":
        from stockagent.data_sync.packed_snapshots import sha256_file

        donor = real(base / row["keep"])
        before = signature(donor.stat())
        if (
            not stat.S_ISREG(before[5])
            or before[2] != row["bytes"]
            or sha256_file(donor) != row["sha"]
            or signature(donor.stat()) != before
        ):
            raise SnapshotError(
                "unacknowledged retirement still requires a verified donor"
            )
        _record(db, row, "absent_after_intent")
    return True


def _apply_row(row, base, db, proc, apply):
    source = real(base / row["target"])
    if signature(source.lstat()) != row["signature"]:
        _record(db, row, "protected", "source_generation_changed")
        return
    token = uuid.uuid4().hex
    _send(
        proc,
        json.dumps(
            {k: v for k, v in row.items() if k != "signature"}
            | {"token": token, "action": "retire" if apply else "check"}
        ),
    )
    qualified = _response(proc)
    if qualified.get("token") != token:
        raise SnapshotError("Windows benchmark qualification token differs")
    if qualified.get("state") == "protected":
        _record(db, row, "protected", str(qualified.get("reason"))[:320])
        return
    allocated = qualified.get("allocated")
    if (
        qualified.get("state") != "verified"
        or type(allocated) is not int
        or allocated < 0
    ):
        raise SnapshotError("Windows benchmark verification did not bind allocation")
    if apply:
        # A lost acknowledgement is never credited from an estimate.
        _record(db, row, "pending", allocation=allocated)
    _send(proc, ("commit " if apply else "retain ") + token)
    done = _response(proc)
    if done.get("token") != token:
        raise SnapshotError("Windows benchmark disposition token differs")
    if done.get("state") == "protected":
        if os.path.lexists(source):
            _record(db, row, "protected", str(done.get("reason"))[:320])
            return
        raise SnapshotError(
            "Windows disposition requires pending-intent reconciliation"
        )
    if apply:
        if done != {
            "state": "retired",
            "token": token,
            "allocated": allocated,
        } or os.path.lexists(source):
            raise SnapshotError("retired benchmark name or allocation differs")
        _record(db, row, "retired", allocation=allocated)
    elif done == {"state": "retained", "token": token}:
        _record(db, row, "qualified", allocation=allocated)
    else:
        raise SnapshotError("read-only verification returned an unexpected state")


def cycle(plan_path, state, *, apply):
    from scripts.retire_local_offline_artifacts import COMMON_OWNER

    os.umask(0o077)
    base = real(testing_disposition.D_WORKFLOW_TESTING_ROOT / "benchmarks")
    cold = Path("/srv/stockagent-packed")
    _check_d_primary_mount(cold)
    if not os.path.samefile(
        Path("/srv/stockagent-d-volume/stockagent-cold-primary/packed"), cold
    ):
        raise SnapshotError("D benchmark and cold volume registration disagree")
    plan = validate_plan(json.loads(real(plan_path).read_bytes()))
    rows = plan["targets"]
    sizes = {r["target"]: r["bytes"] for r in rows}
    real(state).mkdir(parents=True, mode=0o700, exist_ok=True)
    if state == base or state in base.parents or base in state.parents:
        raise SnapshotError("benchmark state overlaps its inputs")
    with (
        real(state / "owner.lock").open("a") as owner,
        closing(sqlite3.connect(real(state / "returns.sqlite"))) as db,
    ):
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db.execute("PRAGMA synchronous=FULL")
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS policy (digest TEXT PRIMARY KEY)")
            db.execute(
                "CREATE TABLE IF NOT EXISTS receipts (target TEXT PRIMARY KEY, phase TEXT, allocated INTEGER, reason TEXT, observed REAL)"
            )
            db.execute(
                "INSERT OR IGNORE INTO policy VALUES (?)", (plan["identity_sha256"],)
            )
            if db.execute("SELECT digest FROM policy").fetchall() != [
                (plan["identity_sha256"],)
            ]:
                raise SnapshotError("journal belongs to another benchmark cohort")
        previous = state / "status.json"
        if previous.is_file():
            record = json.loads(real(previous).read_bytes())
            done = db.execute(
                "SELECT count(*) FROM receipts WHERE phase IN ('retired','absent_after_intent')"
            ).fetchone()[0]
            if (
                apply
                and record.get("contract") == CONTRACT + ".progress"
                and record.get("state") == "complete"
                and record.get("policy_identity_sha256") == plan["identity_sha256"]
                and done == len(rows)
            ):
                return record

        def status(phase):
            counted = {
                r[0]: r[1:]
                for r in db.execute(
                    "SELECT phase,count(*),coalesce(sum(allocated),0) FROM receipts GROUP BY phase"
                )
            }
            complete, reclaimed = counted.get("retired", (0, 0))
            unknown = counted.get("absent_after_intent", (0, 0))[0]
            phases = (
                ("retired", "absent_after_intent")
                if apply
                else ("qualified", "retired", "absent_after_intent")
            )
            checked = sum(
                sizes[target]
                for target, disposition in db.execute(
                    "SELECT target,phase FROM receipts"
                )
                if disposition in phases
            )
            value = {
                "contract": CONTRACT + ".progress",
                "policy_identity_sha256": plan["identity_sha256"],
                "state": phase,
                "observed_at_epoch": time.time(),
                "targets_total": len(rows),
                "removed": complete,
                "absent_after_intent": unknown,
                "protected": counted.get("protected", (0, 0))[0],
                "qualified": counted.get("qualified", (0, 0))[0],
                "reclaimed_allocated_bytes": reclaimed,
                "processed_logical_bytes": checked,
                "logical_bytes": sum(sizes.values()),
                "apply": apply,
            }
            atomic_write_json(state / "status.json", value, durable=True)
            return value

        pending = [r for r in rows if not _check_absent(r, base, db)]
        if not pending:
            return status("complete")
        status("verifying" if not apply else "retiring")
        device = base.stat().st_dev
        with native_owner() as proc:
            for start in range(0, len(pending), 16):
                batch = pending[start : start + 16]
                observed = {
                    "rows": [
                        {
                            "path": r["target"],
                            "kind": "file",
                            "signature": r["signature"],
                            "cross_filesystem": r["signature"][0] != device,
                        }
                        for r in batch
                    ],
                    "root_signature": signature(base.stat()),
                }
                with real(COMMON_OWNER).open("a") as mutation_owner:
                    fcntl.flock(mutation_owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    blockers = artifact_discard._gates(
                        base,
                        observed,
                        ROOT,
                        Path("/srv/stockagent-packed-materialized"),
                        cold,
                        allow_opaque_symlinks=True,
                    )
                    if blockers:
                        for r in batch:
                            _record(db, r, "protected", ",".join(blockers))
                    else:
                        for r in batch:
                            _apply_row(r, base, db, proc, apply)
                status("verifying" if not apply else "retiring")
        count = db.execute(
            "SELECT count(*) FROM receipts WHERE phase='protected'"
        ).fetchone()[0]
        return status("protected" if count else "complete" if apply else "qualified")
