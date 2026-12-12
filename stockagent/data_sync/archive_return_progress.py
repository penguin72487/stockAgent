"""Minute observations and estimates for Penguin's registered single-D return queue.

The storage observer owns these small local records. They cannot admit a write,
mark a checksum verified, change a reader, or authorize deletion.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics

from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_bytes

CONTRACT = "stockagent.archive_return_progress.v1"
REFERENCE = "workspace-headroom-reference.json"
STAGES = ("fund", "copy", "verify", "retire")
RETURN_STAGES = {"copying_D": "copy", "verifying_D": "verify", "retiring_E": "retire"}
BLOCKERS = {
    "dataset_versions",
    "source_replication",
    "catalog",
    "public_publisher",
    "private_publisher",
    "active_object_reader",
    "windows_transport",
    "native_readback",
    "D_capacity",
    "E_reader",
    "backup_stream",
    "D_installer",
    "retirement_intent",
    "retirement_turn",
    "publication_lock",
    "return_retry",
    "capacity_wait",
    "no_candidate",
    "stale_receipt",
}
GIB = 1024**3
LOCKS = {
    "dataset_versions": ("/var/lib/stockagent/lakehouse-control/dataset-versions/owner.lock",),
    "source_replication": ("/var/lib/stockagent/lakehouse-control/source-replication-owner.lock",),
    "catalog": ("/var/lib/stockagent/lakehouse-control/catalog-owner.lock",),
    "backup_stream": ("/var/lib/stockagent/backup-stream/cycle.lock",),
    "D_installer": ("/srv/stockagent-workspace/migration/cold-install-write-owner.lock",),
    "retirement_intent": ("/srv/stockagent-workspace/migration/source-local-exact-repack/source-local-retirement-intent.lock",),
    "retirement_turn": ("/srv/stockagent-workspace/migration/source-local-exact-repack/source-local-retirement-turn.lock",),
    "public_publisher": ("/srv/stockagent-packed/.local-state/locks/publish-retention-global.lock",),
    "private_publisher": (
        "/srv/stockagent-packed/.local-state/private-history/.local-state/locks/publish-retention-global.lock",
    ),
}
HOLDERS = {
    "stockagent-packed-object-placement.service": "E_return",
    "stockagent-cold-tiers.service": "D_funding",
    "stockagent-storage-lifecycle.service": "versions",
    "stockagent-training-recipes.service": "research",
    "stockagent-prepared-stream-install.service": "install",
    "stockagent-backup-stream.service": "backup",
    "stockagent-source-local-retirement.service": "retirement",
}


def holders(sample):
    """Best-effort kernel lock observation. Never take a lock or attribute it by its filename alone."""
    needed = {
        k: sample.get(k)
        for k in ("blocker", "return_blocker")
        if sample["observed_epoch"] - sample["funding_epoch" if k == "blocker" else "return_epoch"] <= 60
        and (
            sample.get(k) in LOCKS
            or sample.get(k) == "publication_lock"
            and sample.get("waiting_on_global") is True
        )
    }
    if not needed:
        return
    try:
        locks = {}
        for line in Path("/proc/locks").read_text().splitlines():
            fields = line.split()
            if len(fields) >= 8 and fields[1] in ("FLOCK", "POSIX", "OFDLCK") and fields[4].isdigit():
                locks.setdefault(fields[5], []).append(fields[4])
        for field, name in needed.items():
            paths = (
                LOCKS["public_publisher"] + LOCKS["private_publisher"]
                if name == "publication_lock"
                else LOCKS[name]
            )
            found = set()
            for path in paths:
                st = os.stat(path)
                key = f"{os.major(st.st_dev):02x}:{os.minor(st.st_dev):02x}:{st.st_ino}"
                for pid in locks.get(key, []):
                    try:
                        units = [
                            s.rsplit("/", 1)[-1]
                            for s in (Path("/proc") / pid / "cgroup").read_text().splitlines()
                        ]
                        found.update(HOLDERS[u] for u in units if u in HOLDERS)
                    except OSError:
                        continue
            if len(found) == 1:
                holder = found.pop()
                if holder != ("D_funding" if field == "blocker" else "E_return"):
                    sample[field + "_holder"] = holder
    except OSError:
        return


def count(value):
    return value if type(value) is int and 0 <= value <= 2**53 - 1 else None


def scalar(value):
    return (
        value
        if (
            type(value) is int
            and 0 <= value <= 2**53 - 1
            or type(value) is float
            and math.isfinite(value)
            and value >= 0
        )
        else None
    )


def utc(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat()


def document(path):
    from stockagent.data_sync.packed_object_placement import regular_document

    try:
        return regular_document(path)
    except FileNotFoundError:
        return {}


def register_reference(evidence, *, policy, supersedes=None):
    """Bind a requested local checkpoint to its exact remaining registered cohort."""
    from stockagent.data_sync import (
        packed_archive_headroom as owner,
        packed_object_placement as placement,
    )

    if policy.get("cold_residency") != "D":
        raise SnapshotError("single D residency is not enrolled")
    state, workspace, cold = (Path(policy[k]) for k in ("state_root", "workspace_root", "cold_root"))
    ev = document(evidence)
    now = datetime.fromisoformat(ev["at_taipei"])
    if now.tzinfo is None:
        raise ValueError("checkpoint has no timezone")
    stamp = now.timestamp()
    q = document(state / "workspace-headroom.json")
    epoch = policy.get("workspace_headroom", {}).get("requested_at_epoch", 0)
    if (
        q.get("contract") != owner.CONTRACT
        or q.get("apply") is not True
        or q.get("cold_residency") != "D"
        or q.get("requested_at_epoch") != epoch
        or not epoch <= ev["queue_sample_epoch"] <= stamp <= q["observed_at_epoch"]
        or ev.get("unknown_objects_touched_by_placement") != 0
        or ev.get("D_durable_reserve") != owner.D_RESERVE_BYTES
    ):
        raise SnapshotError("reference and placement observation do not match")
    locations = placement.Locations(state, workspace, cold)
    index = locations._reader()
    if index is None:
        raise SnapshotError("reference needs the original registered location index")
    cohort = {}
    for row in index.execute("SELECT * FROM objects WHERE state!='E_retired'"):
        if row["state"] not in {"E_ready", "D_unlink_pending", "E_authoritative"}:
            raise SnapshotError("unrecognized placement state")
        descriptor = owner._descriptor(dict(row))
        cohort[(row["authority"], row["relative"])] = descriptor
    after_objects = after_bytes = 0
    for folder in (state / "returns").iterdir():
        if folder.stat().st_mtime < ev["queue_sample_epoch"]:
            continue
        j = document(folder / "journal.json")
        if j.get("state") != "completed" or j["observed_at_epoch"] <= ev["queue_sample_epoch"]:
            continue
        plan = document(folder / "plan.json")
        obj = plan["object"]
        row = locations.get(obj["authority"], obj["relative"])
        if (
            owner._identity(plan) != folder.name
            or j.get("plan_sha256") != folder.name
            or not row
            or row["retired_by"] != folder.name
            or row["state"] != "E_retired"
            or j.get("independent_D_readback") is not True
            or owner._descriptor(row) != obj
        ):
            raise SnapshotError("reference contains an unverified return")
        cohort[(row["authority"], row["relative"])] = obj
        after_objects += 1
        after_bytes += obj["bytes"]
    sizes = sum(v["bytes"] for v in cohort.values())
    small = sum(v["bytes"] < owner.packed.MIN_NATIVE_IMMUTABLE_HASH_BYTES for v in cohort.values())
    if "small_remaining_objects" in ev and small != ev["small_remaining_objects"]:
        raise SnapshotError("small archive cohort differs from the checkpoint")
    if (
        len(cohort) != ev["remaining_E_objects"]
        or sizes != ev["remaining_E_bytes"]
        or len(cohort) - after_objects != q["remaining_archive_objects"]
        or sizes - after_bytes != q["remaining_archive_bytes"]
    ):
        raise SnapshotError("cohort is changing or differs from the supplied checkpoint")
    digest = hashlib.sha256()
    for key in sorted(cohort):
        digest.update(json.dumps(cohort[key], sort_keys=True, separators=(",", ":")).encode() + b"\n")
    result = {
        "contract": CONTRACT + ".reference",
        "epoch": epoch,
        "stamp": stamp,
        "objects": len(cohort),
        "bytes": sizes,
        "total_objects": len(cohort) + q["completed_objects"] - after_objects,
        "total_bytes": sizes + q["completed_bytes"] - after_bytes,
        "D_free": ev["D_available_bytes"],
        "funded": ev["D_physical_allocation_saved"],
        "cohort_sha256": digest.hexdigest(),
        "evidence_sha256": hashlib.sha256(evidence.read_bytes()).hexdigest(),
    }
    if "small_remaining_objects" in ev:
        result["small_objects"] = small
    if "compare_finish_epoch" in ev:
        target = scalar(ev["compare_finish_epoch"])
        if not target or not stamp < target <= stamp + 366*86400:
            raise SnapshotError("invalid prior completion estimate")
        result["compare_finish_epoch"] = target
    # The observer's metadata does not acquire the transfer queue's writer lease.
    # Preserve the prior checkpoint, even if the operator call is interrupted mid-change.
    with owner.packed._try_publication_lock(state / "workspace-headroom-reference.lock"):
        previous = document(state / REFERENCE)
        if previous == result:
            return result
        if previous:
            if (not isinstance(supersedes, str) or re.fullmatch(r"[a-f0-9]{64}", supersedes) is None
                    or supersedes != previous.get("cohort_sha256") or previous.get("epoch") != epoch
                    or previous.get("total_objects") != result["total_objects"]
                    or previous.get("total_bytes") != result["total_bytes"] or previous["stamp"] >= stamp):
                raise SnapshotError("a different reference is enrolled")
            archive = state / "workspace-headroom-references"
            archive.mkdir(mode=0o700, exist_ok=True)
            if archive.resolve(strict=True) != archive:
                raise SnapshotError("redirected return reference archive")
            path = archive / (previous["cohort_sha256"] + ".json")
            if path.exists() and document(path) != previous:
                raise SnapshotError("previous return reference differs from its archive")
            if not path.exists():
                atomic_write_bytes(path, json.dumps(previous, sort_keys=True).encode(), mode=0o600)
        elif supersedes is not None:
            raise SnapshotError("previous return reference is missing")
        atomic_write_bytes(state / REFERENCE, json.dumps(result, sort_keys=True).encode(), mode=0o600)
    return result


def _stage_cost(samples, quantity, size, key):
    """Nonnegative setup plus seconds per GiB. Retirement is per object."""
    timed = [
        (s["bytes"] / GIB, s[key])
        for s in samples
        if isinstance(s, dict)
        and count(s.get("bytes"))
        and scalar(s.get(key)) is not None
        and 0 < s[key] <= 7200
    ]
    if not timed:
        return None
    xs, ys = zip(*timed)
    if key == "retire_seconds":
        return statistics.median(ys) * quantity
    # Until sizes span a useful range, use the measured aggregate byte rate.
    intercept, slope = 0, sum(ys) / sum(xs)
    if len(timed) >= 3 and min(xs) <= max(xs) / 2:
        xbar, ybar = statistics.mean(xs), statistics.mean(ys)
        spread = sum((x - xbar) ** 2 for x in xs)
        slope = max(0.0, sum((x - xbar) * (y - ybar) for x, y in timed) / spread)
        intercept = ybar - slope * xbar
        if intercept < 0:
            intercept = 0
            slope = sum(x * y for x, y in timed) / sum(x * x for x in xs)
    return intercept * quantity + slope * size / GIB


def _working_intervals(returns, grants):
    """Measured occupied seconds only. Do not double count overlapping observations."""
    families = []
    for rows, clock, fields, limit in (
            (returns, "observed_at_epoch", ("copy_seconds", "verify_seconds", "retire_seconds"), 64),
            (grants, "finished_epoch", ("seconds",), 32)):
        spans = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            finish = scalar(row.get(clock))
            times = [scalar(row.get(k)) for k in fields]
            if finish and all(s is not None and 0 < s <= 7200 for s in times):
                spans.append((finish - sum(times), finish))
        if len(spans) < 2:
            return (), 0
        families.append((spans, min(t for _, t in spans) if len(rows) >= limit else 0))
    return sorted(families[0][0] + families[1][0]), max(f[1] for f in families)


def _forecast(samples, current, active_floor, *, intervals=((), 0)):
    estimates = []
    for window in (6 * 3600, 15 * 60):
        past = next((s for s in samples if current["t"] - s["t"] <= window), None)
        if not past:
            continue
        dt = current["t"] - past["t"]
        moved = past["bytes"] - current["bytes"]
        files = past["objects"] - current["objects"]
        if dt < 120 or moved <= 0 or files < 2:
            continue
        r = moved / dt
        seconds = current["bytes"] / r
        # A reservation consumes no physical blocks. A new reservation belongs
        # in today's remaining workload, not in the historical rate at which
        # D actually became available.
        if "physical_gap" in current and "physical_gap" in past:
            net = past["physical_gap"] - current["physical_gap"]
        elif "physical_gap" in current and past.get("t") != samples[0].get("t"):
            continue  # Wait for two comparable samples from the new observer.
        else:
            net = past["gap"] - current["gap"]
        fund_seconds = 0
        if current["gap"]:
            if net <= 0:
                continue
            fund_seconds = current["gap"] * dt / net
            seconds = max(seconds, fund_seconds)
        spans, first_covered = intervals
        start = max(past["t"], first_covered)
        end = current["t"]
        cursor, busy, interval_count = start, 0, 0
        for begin, finish in spans:
            if finish > start and finish <= end:
                busy += max(0, finish-max(begin, cursor))
                cursor = max(cursor, finish)
                interval_count += 1
        duty = busy/(end-start) if end-start >= 300 and interval_count >= 4 and busy > 0 else None
        measured_work = active_floor / duty if duty else active_floor
        estimates.append((max(seconds, measured_work), r, dt, fund_seconds, duty))
    if not estimates:
        return {}
    return {
        "finish_epoch": current["t"] + estimates[0][0],
        "fast_epoch": current["t"] + min(v[0] for v in estimates),
        "slow_epoch": current["t"] + max(v[0] for v in estimates),
        "fund_fast_epoch": current["t"] + min(v[3] for v in estimates),
        "fund_slow_epoch": current["t"] + max(v[3] for v in estimates),
        "bytes_per_second": estimates[0][1],
        "sample_seconds": estimates[0][2],
        "measured_work_fraction": estimates[0][4],
    }


def _migration_runway(funding, previous_samples, *, now, free, funding_at, saved, reserve):
    """Estimate the active migration target from net physical D capacity."""
    target = count(funding.get("D_migration_target_bytes"))
    samples = [
        row for row in previous_samples[-81:]
        if isinstance(row, dict) and scalar(row.get("at")) is not None
        and now - 3600 <= row["at"] < now
        and count(row.get("free")) is not None and count(row.get("saved")) is not None
        and row["saved"] <= saved
    ]
    if target is None or target < reserve or now - funding_at > 300:
        return None, samples
    shortfall = max(0, target - free)
    result = {"target_bytes": target, "shortfall_bytes": shortfall}
    if not shortfall:
        return result, []
    samples.sort(key=lambda row: row["at"])
    if not samples or now - samples[-1]["at"] >= 45:
        samples.append({"at": now, "free": free, "saved": saved})
    rates = []
    for window in (900, 3600):
        start = next((row for row in samples if row["at"] >= now-window), None)
        if start is None or now - start["at"] < 300:
            continue
        if start["free"] >= free or start["saved"] >= saved:
            if window == 900:
                break  # Recent net recovery has paused.
            continue
        duration = now - start["at"]
        rates.append(((free - start["free"]) / duration, duration))
    if rates:
        rate, duration = rates[-1]
        result.update(finish_epoch=now + shortfall / rate,
                      fast_epoch=now + shortfall / max(row[0] for row in rates),
                      slow_epoch=now + shortfall / min(row[0] for row in rates),
                      net_bytes_per_second=rate, sample_seconds=duration)
    return result, samples


def observe(q, f, reference, history, *, now, free):
    from stockagent.data_sync.packed_archive_headroom import (
        CONTRACT as OWNER,
        D_RESERVE_BYTES,
    )

    if (
        q.get("contract") != OWNER
        or q.get("cold_residency") != "D"
        or q.get("apply") is not True
        or f.get("contract") != "stockagent.archive_return_capacity_recovery.v1"
        or type(f.get("source_objects_deleted")) is not int
        or f["source_objects_deleted"] != 0
    ):
        return None, history
    epoch = q.get("requested_at_epoch")
    n, b, done, finished = (
        count(q.get(k))
        for k in (
            "remaining_archive_objects",
            "remaining_archive_bytes",
            "completed_objects",
            "completed_bytes",
        )
    )
    saved, verified = (count(f.get(k)) for k in ("reclaimed_D_allocated_bytes", "verified_objects"))
    qs, fs = scalar(q.get("observed_at_epoch")), scalar(f.get("observed_at_epoch"))
    if (
        None in (count(epoch), n, b, done, finished, saved, verified, qs, fs, count(free))
        or max(qs, fs) > now + 5
    ):
        return None, history
    scope = [epoch, n + done, b + finished]
    matched = (
        reference.get("contract") == CONTRACT + ".reference"
        and [reference.get(k) for k in ("epoch", "total_objects", "total_bytes")] == scope
        and count(reference.get("objects")) is not None
        and n <= reference["objects"]
        and count(reference.get("bytes")) is not None
        and b <= reference["bytes"]
        and scalar(reference.get("stamp")) is not None
        and 0 < reference["stamp"] <= now + 5
        and count(reference.get("D_free")) is not None
    )
    anchor = (
        dict(
            t=reference["stamp"],
            objects=reference["objects"],
            bytes=reference["bytes"],
            gap=max(0, reference["bytes"] + D_RESERVE_BYTES - reference["D_free"]),
            physical_gap=max(0, reference["bytes"] + D_RESERVE_BYTES - reference["D_free"]),
        )
        if matched
        else None
    )
    stage = RETURN_STAGES.get(q.get("return_stage")) if q.get("state") == "returning" else None
    active = count(q.get("active_object_bytes")) or 0
    copied = min(active, count(q.get("active_object_copied_bytes")) or 0)
    reservation = count(q.get("prepared_D_install_reserved_bytes")) or 0
    # Installed bytes already consume free space and still belong to E until the handoff closes.
    in_flight = copied if stage == "copy" else active if stage in ("verify", "retire") else 0
    gap = max(0, b + D_RESERVE_BYTES + reservation - free - min(in_flight, b)) if n else 0
    physical_gap = max(0, b + D_RESERVE_BYTES - free - min(in_flight, b)) if n else 0
    current = dict(t=now, objects=n, bytes=b, gap=gap, physical_gap=physical_gap)
    runway_samples = history.get("migration_runway_samples")
    runway, runway_samples = _migration_runway(
        f, runway_samples if isinstance(runway_samples, list) else [], now=now, free=free,
        funding_at=fs, saved=saved, reserve=D_RESERVE_BYTES)
    if history.get("scope") != scope:
        history = {}
    funds = f.get("stage_samples") if isinstance(f.get("stage_samples"), list) else []
    grant_times = sorted({
        stamp for sample in funds[:32]
        if isinstance(sample, dict) and count(sample.get("saved"))
        and (stamp := scalar(sample.get("finished_epoch"))) is not None and 0 < stamp <= now
    })
    resume = scalar(history.get("capacity_resume_epoch"))
    resume = resume if resume is not None and 0 <= resume <= now else 0
    # The first grant after a long interruption starts a new wall-clock
    # sample. Pre-interruption receipts still prove completed work and stage
    # costs, while their waiting time cannot predict the current queue.
    for previous, grant in zip(grant_times, grant_times[1:]):
        if grant - previous >= 15 * 60:
            resume = max(resume, grant)
    first_sample = max(now - 6 * 3600, resume)
    resampling = bool(n and 0 < resume == first_sample and (not anchor or resume > anchor["t"]))
    rows = [
        s
        for s in history.get("samples", [])
        if isinstance(s, dict)
        and all(scalar(s.get(k)) is not None for k in ("t", "objects", "bytes", "gap"))
        and ("physical_gap" not in s or count(s["physical_gap"]) is not None)
        and first_sample <= s["t"] <= now
        and s["bytes"] >= b
        and s["objects"] >= n
    ][-365:]
    if anchor and first_sample <= anchor["t"] < now:
        rows = [s for s in rows if s["t"] >= anchor["t"]]
        if not rows or rows[0]["t"] > anchor["t"]:
            rows.insert(0, anchor)
    fresh = now - qs <= 180 and (now - fs <= 300 or gap == 0)
    if fresh and (not rows or now - rows[-1]["t"] >= 45):
        rows.append(current)
    history = {"scope": scope, "samples": rows, "capacity_resume_epoch": resume,
               "migration_runway_samples": runway_samples}
    returns = q.get("stage_samples") if isinstance(q.get("stage_samples"), list) else []
    units = [
        s
        for s in funds[:32]
        if isinstance(s, dict)
        and count(s.get("saved")) is not None
        and count(s.get("bytes"))
        and scalar(s.get("seconds"))
        and s["seconds"] <= 7200
    ]
    elapsed = sum(s["seconds"] for s in units)
    gain = sum(s["saved"] for s in units)
    fund_speed = gain / elapsed if gain and elapsed else 0
    stages = {}
    stage_keys = {
        "copy": "copy_seconds",
        "verify": "verify_seconds",
        "retire": "retire_seconds",
    }
    small_n, small_b = (
        count(q.get("small_remaining_objects")),
        count(q.get("small_remaining_bytes")),
    )
    small_samples = [
        s
        for s in returns[-64:]
        if isinstance(s, dict) and count(s.get("bytes")) is not None and s["bytes"] < 64 * 1024**2
    ]
    large_samples = [
        s
        for s in returns[-64:]
        if isinstance(s, dict) and count(s.get("bytes")) is not None and s["bytes"] >= 64 * 1024**2
    ]
    for k, key in stage_keys.items():
        stage_left = n - (
            1
            if active
            and (k == "copy" and stage in ("verify", "retire") or k == "verify" and stage == "retire")
            else 0
        )
        byte_left = b - (in_flight if k == "copy" else active if k == "verify" and stage == "retire" else 0)
        stages[k] = {
            "work_seconds": _stage_cost(returns[-64:], max(0, stage_left), max(0, byte_left), key)
            if n
            else 0,
            "sample_objects": sum(
                isinstance(s, dict) and scalar(s.get(key)) is not None for s in returns[-64:]
            ),
        }
        if k != "retire" and None not in (small_n, small_b) and small_n <= n and small_b <= b:
            # A mounted small copy avoids a Windows process startup per file.
            # Fit the two real size bands separately once both have timed evidence.
            small_done = active < 64 * 1024**2 and bool(active)
            ns = small_n - (n - stage_left if small_done else 0)
            bs = small_b - (b - byte_left if small_done else 0)
            small_cost = _stage_cost(small_samples, max(0, ns), max(0, bs), key) if ns else 0
            large_cost = (
                _stage_cost(large_samples, max(0, stage_left - ns), max(0, byte_left - bs), key)
                if stage_left > ns
                else 0
            )
            if None not in (small_cost, large_cost):
                stages[k]["work_seconds"] = small_cost + large_cost
    stages["fund"] = {
        "work_seconds": gap / fund_speed if gap and fund_speed else None if gap else 0,
        "sample_objects": len(units),
    }
    last_grant = scalar(f.get("last_verified_epoch"))
    # A live waiter is not evidence that the capacity dependency will reopen.
    # Stop extrapolating old throughput through a full recent-rate window
    # with no verified grant while the return owner cannot admit a write.
    capacity_stalled = bool(gap and q.get("error_type") == "D_capacity"
        and f.get("state") in ("waiting_owner", "retry_scheduled", "encoding")
        and last_grant is not None and now - last_grant >= 15 * 60)
    # One confirmed grant opens the post-stall clock. A second is required
    # to time renewed capacity production when D still has a shortfall.
    measuring_capacity = resampling and gap > 0 and sum(stamp >= resume for stamp in grant_times) < 2
    # Gross lock-held service times are disjoint. Wall-clock rates already include mutual waits.
    floor = sum(s["work_seconds"] or 0 for s in stages.values())
    forecast = (_forecast(rows, current, floor, intervals=_working_intervals(returns[-64:], funds[:32]))
                if fresh and n and not (capacity_stalled or measuring_capacity) else {})
    recent = next((s for s in rows if 0 <= now - s["t"] <= 15 * 60), None)
    if forecast and recent and now-recent["t"] >= 5*60:
        forecast["recent_bytes_per_second"] = max(0, recent["bytes"]-b)/(now-recent["t"])
        forecast["recent_sample_seconds"] = now-recent["t"]
    if n == b == 0 and q.get("state") == "cold_resident" and q.get("pending_returns") == 0:
        forecast = {"finish_epoch": qs, "fast_epoch": qs, "slow_epoch": qs}
    if forecast and n:
        early, late = forecast["fast_epoch"], forecast["slow_epoch"]
        stages["retire"].update(first_finish_epoch=early, last_finish_epoch=late)
        delay = stages["fund"]["work_seconds"] or 0
        stages["fund"].update(
            first_finish_epoch=min(early, max(now + delay, forecast["fund_fast_epoch"])),
            last_finish_epoch=min(late, max(now + delay, forecast["fund_slow_epoch"])),
        )
        retire_tail = _stage_cost(returns[-64:], 1, 0, "retire_seconds")
        if retire_tail is not None:
            stages["verify"].update(
                first_finish_epoch=max(now, early - retire_tail),
                last_finish_epoch=max(now, late - retire_tail),
            )
            big, small = (
                count(q.get("largest_remaining_object_bytes")),
                count(q.get("smallest_remaining_object_bytes")),
            )
            if None not in (big, small) and 0 < small <= big:
                tails = [_stage_cost(returns[-64:], 1, size, "verify_seconds") for size in (big, small)]
                if None not in tails:
                    stages["copy"].update(
                        first_finish_epoch=max(now, early - retire_tail - max(tails)),
                        last_finish_epoch=max(now, late - retire_tail - min(tails)),
                    )
                    # The final pack needs D admission before its write starts.
                    # Preserve that ordering when clearance and return have
                    # the same limiting wall-clock rate.
                    for bound, size in (("first_finish_epoch", big), ("last_finish_epoch", small)):
                        copy_time = _stage_cost(returns[-64:], 1, size, "copy_seconds") or 0
                        stages["fund"][bound] = min(
                            stages["fund"][bound], max(now, stages["copy"][bound] - copy_time)
                        )
    elif forecast:
        for item in stages.values():
            item.update(first_finish_epoch=qs, last_finish_epoch=qs)
    issue = f.get("blocker") if f.get("blocker") in BLOCKERS else None
    turn = q.get("error_type")
    return_issue = (
        turn
        if turn in ("D_capacity", "E_reader")
        else "publication_lock"
        if turn == "PackedPublicationBusy"
        else "windows_transport"
        if "interop" in str(q.get("reason", "")).lower()
        else "return_retry"
        if turn
        else None
    )
    if return_issue == "publication_lock":
        resource = str(q.get("reason", "")).removeprefix("publication owner busy: ")
        return_issue = {
            "source-replication-owner.lock": "source_replication",
            "cycle.lock": "backup_stream",
            "catalog-owner.lock": "catalog",
            "cold-install-write-owner.lock": "D_installer",
            "source-local-retirement-intent.lock": "retirement_intent",
            "source-local-retirement-turn.lock": "retirement_turn",
        }.get(resource, return_issue)
    if not fresh:
        issue = "stale_receipt"
    sampled = dict(
        contract=CONTRACT,
        observed_epoch=now,
        return_epoch=qs,
        progress_epoch=scalar(q.get("progress_observed_at_epoch")) or qs,
        funding_epoch=fs,
        remaining_bytes=b,
        remaining_objects=n,
        completed_bytes=finished,
        completed_objects=done,
        D_free=free,
        E_free=count(q.get("available_bytes")),
        small_objects=count(q.get("small_remaining_objects")),
        D_saved=saved,
        D_verified=verified,
        D_gap=gap,
        D_prepared=reservation,
        D_reserve=D_RESERVE_BYTES,
        E_reclaimed=count(q.get("reclaimed_E_allocated_bytes")),
        phase=stage,
        funding_state=f.get("state"),
        blocker=issue,
        return_blocker=return_issue,
        waiting_on_global=q.get("reason") == "publication owner busy: publish-retention-global.lock",
        active_bytes=active if stage else None,
        active_copied_bytes=copied if stage else None,
        stages=stages,
        forecast=forecast,
        forecast_waiting_for_D_release=capacity_stalled,
        forecast_sampling_after_D_release=bool(resampling and fresh and not forecast and not capacity_stalled),
    )
    if runway is not None:
        sampled["migration_runway"] = runway
    if matched:
        sampled["reference"] = {
            "epoch": reference["stamp"],
            "bytes": reference["bytes"],
            "objects": reference["objects"],
            "returned_bytes": reference["bytes"] - b,
            "returned_objects": reference["objects"] - n,
        }
        old_small = count(reference.get("small_objects"))
        if old_small is not None and small_n is not None and small_n <= old_small <= reference["objects"]:
            sampled["reference"]["small_objects"] = old_small
        target = scalar(reference.get("compare_finish_epoch"))
        if target and reference["stamp"] < target < reference["stamp"] + 366*86400:
            sampled["reference"]["compare_finish_epoch"] = target
    fund_bytes = count(f.get("active_object_bytes"))
    if fresh and f.get("state") == "encoding" and fund_bytes and units:
        start = scalar(f.get("active_started_epoch"))
        projected = (start + fund_bytes * elapsed / sum(s["bytes"] for s in units)) if start else None
        if projected and projected >= now:
            stages["fund"]["active_finish_epoch"] = projected
    if fresh and stage and active:
        start = scalar(q.get("return_stage_started_epoch"))
        if start and start <= now + 5:
            finish = now
            for k in STAGES[STAGES.index(stage) :]:
                estimate = _stage_cost(returns[-64:], 1, active, stage_keys[k])
                if k == stage and k == "copy" and 0 < copied < active and now - start >= 2:
                    finish = now + (active - copied) * (now - start) / copied
                elif estimate is None:
                    break
                elif k == stage:
                    finish = start + estimate
                    if finish < now:
                        break
                else:
                    finish += estimate
                stages[k]["active_finish_epoch"] = finish
    return sampled, history


def public(value, *, now):
    """Revalidate the public schema at the gateway. Source paths and journal contents stay local."""
    if not isinstance(value, dict) or value.get("contract") != CONTRACT:
        return None
    stamps = [scalar(value.get(k)) for k in ("observed_epoch", "return_epoch", "funding_epoch")]
    if any(t is None or not 0 < t <= now + 5 for t in stamps):
        return None
    observed, queue, funding = stamps
    metrics = {
        k: count(value.get(k))
        for k in (
            "remaining_bytes",
            "remaining_objects",
            "completed_bytes",
            "completed_objects",
            "D_free",
            "E_free",
            "D_saved",
            "D_verified",
            "D_gap",
            "D_prepared",
            "D_reserve",
            "E_reclaimed",
            "active_bytes",
            "active_copied_bytes",
            "small_objects",
        )
    }
    if any(
        metrics[k] is None
        for k in (
            "remaining_bytes",
            "remaining_objects",
            "D_gap",
            "D_saved",
            "D_verified",
        )
    ):
        return None
    stale = now - observed > 150 or now - queue > 180 or (now - funding > 300 and metrics["D_gap"] > 0)

    def date(t, *, future=False):
        if scalar(t) is None or not 0 < t <= observed + 20 * 366 * 86400 or future and (stale or t < now):
            return None
        return utc(t)

    phases = {
        "encoding",
        "verified",
        "waiting_owner",
        "retry_scheduled",
        "runway_funded",
        "queue_drained",
        "inventory_scanning",
        "awaiting_eligible_object",
        "temporary_space_in_use",
        "waiting_return_observation",
    }
    raw = value.get("forecast")
    forecast = None
    if not stale and isinstance(raw, dict):
        middle, early, late = [scalar(raw.get(k)) for k in ("finish_epoch", "fast_epoch", "slow_epoch")]
        complete = metrics["remaining_objects"] == metrics["remaining_bytes"] == 0
        if (
            None not in (early, middle, late)
            and early <= middle <= late
            and date(late)
            and (complete or middle >= now)
        ):
            forecast = {
                "finish_at": date(middle),
                "fast_at": date(early),
                "slow_at": date(late),
                "bytes_per_second": scalar(raw.get("bytes_per_second")),
                "sample_seconds": scalar(raw.get("sample_seconds")),
                "recent_bytes_per_second": scalar(raw.get("recent_bytes_per_second")),
                "recent_sample_seconds": scalar(raw.get("recent_sample_seconds")),
            }
            working = scalar(raw.get("measured_work_fraction"))
            if working is not None and 0 < working <= 1:
                forecast["measured_work_fraction"] = working
    runway = None
    raw_runway = value.get("migration_runway")
    if isinstance(raw_runway, dict) and now-observed <= 150 and now-funding <= 300:
        target = count(raw_runway.get("target_bytes"))
        shortfall = count(raw_runway.get("shortfall_bytes"))
        free = metrics["D_free"]
        if target and free is not None and shortfall == max(0, target-free):
            runway = {"target_bytes": target, "shortfall_bytes": shortfall}
            middle, early, late = [scalar(raw_runway.get(k)) for k in
                                   ("finish_epoch", "fast_epoch", "slow_epoch")]
            rate = scalar(raw_runway.get("net_bytes_per_second"))
            duration = scalar(raw_runway.get("sample_seconds"))
            if (shortfall and rate and duration and 300 <= duration <= 3600
                    and None not in (early, middle, late)
                    and now <= early <= middle <= late <= observed + 366 * 86400):
                runway.update(finish_at=utc(middle), fast_at=utc(early), slow_at=utc(late),
                              net_bytes_per_second=rate, sample_seconds=duration)
    stages = {}
    source = value.get("stages") if isinstance(value.get("stages"), dict) else {}
    for key in STAGES:
        row = source.get(key) if isinstance(source.get(key), dict) else {}
        stages[key] = {
            "work_seconds": scalar(row.get("work_seconds")) if not stale else None,
            "sample_objects": count(row.get("sample_objects")),
            "active_finish_at": date(row.get("active_finish_epoch"), future=True),
        }
        early, late = (
            scalar(row.get("first_finish_epoch")),
            scalar(row.get("last_finish_epoch")),
        )
        if forecast and None not in (early, late) and early <= late:
            stages[key].update(finish_from=date(early), finish_to=date(late))
    reference = value.get("reference")
    baseline = None
    if isinstance(reference, dict) and date(reference.get("epoch")) and reference["epoch"] <= observed:
        r = {k: count(reference.get(k)) for k in ("objects", "bytes", "returned_objects", "returned_bytes")}
        if (
            None not in r.values()
            and r["objects"] - r["returned_objects"] == metrics["remaining_objects"]
            and r["bytes"] - r["returned_bytes"] == metrics["remaining_bytes"]
        ):
            baseline = {**r, "at": utc(reference["epoch"])}
            prior_small = count(reference.get("small_objects"))
            if (prior_small is not None and metrics["small_objects"] is not None
                    and metrics["small_objects"] <= prior_small <= r["objects"]):
                baseline["small_objects"] = prior_small
            compare = scalar(reference.get("compare_finish_epoch"))
            if compare and reference["epoch"] < compare < reference["epoch"] + 366*86400:
                baseline["compare_finish_at"] = date(compare)
    return {
        **metrics,
        "contract": CONTRACT,
        "observed_at": utc(observed),
        "return_at": utc(queue),
        "progress_at": date(value.get("progress_epoch")) if scalar(value.get("progress_epoch")) is not None else utc(queue),
        "funding_at": utc(funding),
        "stale": stale,
        "phase": value.get("phase") if value.get("phase") in STAGES else None,
        "funding_state": value.get("funding_state")
        if isinstance(value.get("funding_state"), str) and value["funding_state"] in phases
        else None,
        "blocker": value.get("blocker")
        if isinstance(value.get("blocker"), str) and value["blocker"] in BLOCKERS
        else None,
        "return_blocker": value.get("return_blocker")
        if isinstance(value.get("return_blocker"), str) and value["return_blocker"] in BLOCKERS
        else None,
        **{
            k: value[k]
            for k in ("blocker_holder", "return_blocker_holder")
            if not stale and isinstance(value.get(k), str) and value[k] in HOLDERS.values()
        },
        "reference": baseline,
        "stages": stages,
        "forecast": forecast,
        "migration_runway": runway,
        "forecast_waiting_for_D_release": not stale and value.get("forecast_waiting_for_D_release") is True,
        "forecast_sampling_after_D_release": not stale and value.get("forecast_sampling_after_D_release") is True,
    }
