#!/usr/bin/env python3
"""Bounded native background packet; never called by an HTTP request."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, time, timedelta
import fcntl
import json
import os
from pathlib import Path
import resource
import stat
import subprocess
import sys
from threading import Lock
from time import perf_counter
from zoneinfo import ZoneInfo

from stockagent.live.score_attribution_store import attribution_root, captured_revisions, read_object, write_private_json


_INPUT_SLOT = Lock()


def _host_room(proc=Path("/proc"), cgroups=Path("/sys/fs/cgroup")):
    """Minimum visible host, cgroup-v2 and process headroom. No swap credit."""
    def number(number):
        if not number.isascii() or not number.isdecimal():
            raise ValueError("malformed memory counter")
        return int(number)
    def counters(path):
        return {row[0][:-1]: number(row[1]) * 1024 for line in path.read_text().splitlines()
                if len(row := line.split()) == 3 and row[-1] == "kB" and row[0].endswith(":")}
    memory = counters(proc / "meminfo")
    room = memory["MemAvailable"]
    overcommit = (proc / "sys/vm/overcommit_memory").read_text().strip()
    if overcommit not in ("0", "1", "2"):
        raise ValueError("unknown commit policy")
    if overcommit == "2":
        room = min(room, memory["CommitLimit"] - memory["Committed_AS"])
    member, = (line[3:] for line in (proc/"self/cgroup").read_text().splitlines() if line.startswith("0::"))
    if not member.startswith("/") or ".." in Path(member).parts:
        raise ValueError("invalid cgroup")
    group = cgroups / member.lstrip("/")
    while group != cgroups:
        ceilings = [(group/k).read_text().strip() for k in ("memory.high","memory.max")]
        finite = [number(v) for v in ceilings if v != "max"]
        if finite:
            room = min(room, min(finite) - number((group/"memory.current").read_text().strip()))
        group = group.parent
    for which, field in ((resource.RLIMIT_AS,"VmSize"),(resource.RLIMIT_DATA,"VmData")):
        soft, _ = resource.getrlimit(which)
        if soft != resource.RLIM_INFINITY:
            room = min(room, soft - counters(proc/"self/status")[field])
    return max(0,room)


class _InputReservations:
    """Exclusive per-packet accounting under the service's existing flock.

    No second scheduler, durable allocation file, swap allowance or synthetic
    success. The grant is local to this role. Unrelated processes can consume
    memory concurrently, so shrink it again after the model is resident.
    """
    def __init__(self, root, lease):
        self.root, self.lease, self.pid = root, lease, os.getpid()
        self.ceiling = 0
        self.grants = self.releases = 0
        self.denials = {}
        self.last_bytes = 0

    def _owns_worker(self):
        if self.pid != os.getpid() or self.lease.closed:
            return False
        fd = self.lease.fileno()
        held = os.fstat(fd)
        name = (self.root / ".worker.lock").lstat()
        if not (stat.S_ISREG(name.st_mode) and held.st_nlink == 1 and os.path.samestat(held,name)):
            return False
        # Reading fdinfo does not acquire, replace or upgrade a lease.
        for row in Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines():
            fields = row.split()
            if (fields[:1] == ["lock:"] and fields[2:6] == ["FLOCK","ADVISORY","WRITE",str(self.pid)]
                    and fields[-2:] == ["0","EOF"]):
                return True
        return False

    def _refuse(self, reason):
        self.denials[reason] = self.denials.get(reason,0)+1
        return None

    def _available(self):
        try:
            if not self._owns_worker():
                return self._refuse("worker_lease")
            room = _host_room()
        except (OSError, ValueError, KeyError):
            return self._refuse("measurement")
        # Retain the source cache policy's proportional share for model,
        # adjoints, native allocators and other work, with no fixed GiB cap.
        return room - (room+3)//4 or self._refuse("memory")

    def remaining(self):
        from stockagent.live.score_attribution_worker import StudyDeferred
        room = self._available()
        if not self.ceiling or not room:
            raise StudyDeferred("pending", component="prepared_memory")
        self.ceiling = self.last_bytes = min(self.ceiling, room)
        return self.ceiling

    @contextmanager
    def __call__(self, directory, observed, reference):
        from stockagent.live.score_delta_inputs import InputAllowanceExceeded
        from stockagent.live.score_attribution_worker import StudyDeferred
        if not _INPUT_SLOT.acquire(blocking=False):
            yield self._refuse("busy")
            return
        try:
            if (directory.resolve(strict=True) != directory or directory.parents[2] != self.root / "revisions"
                    or read_object(directory/"capture.json",8192)["receipt_id"] != observed):
                yield self._refuse("selection")
                return
            fixed = read_object(directory/"reference.json",8192)
            if ((fixed["input_receipt"],fixed["receipt_id"]) != (observed,reference)
                    or fixed.get("source_kind") is not None):
                yield self._refuse("reference")
                return
            granted = self._available()
            if granted is None:
                yield None
                return
            self.grants += 1
            self.ceiling = self.last_bytes = granted
            try:
                yield granted
            except InputAllowanceExceeded as ex:
                self._refuse("input_arrays")
                raise StudyDeferred("pending",component="prepared_memory") from ex
            finally:
                self.ceiling = 0
                self.releases += 1
        finally:
            _INPUT_SLOT.release()

    def summary(self):
        return dict(granted=self.grants, released=self.releases, active=bool(self.ceiling),
                    denied=dict(self.denials), last_input_ceiling_bytes=self.last_bytes)


def _scheduled_lane(now):
    # A native load can overrun its cooperative budget. Isolating work by
    # timer quantum ensures this cannot indefinitely starve another lane.
    lanes = ("rank_close", "opening", "rank_retained", "reconstruction", "close_exact")
    return lanes[int(now.timestamp() // 300) % len(lanes)]


def _merge_proof_counts(current, observed):
    for phase, states in observed.items():
        combined = current.setdefault(phase, {})
        for state, count in states.items():
            combined[state] = combined.get(state, 0) + count


def _cuda_preflight(repo, root, *, now, receipt):
    # One strict compute preflight under this offline worker's lease per
    # boot, pinned release and after-hours window, never during the open.
    prior = now - timedelta(days=int(now.time() < time(7, 29)))
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    path = root / "native_cuda_preflight.json"
    identity = {"boot":boot,"release":receipt,"study_window":prior.date().isoformat()}
    try:
        prior_proof = read_object(path,8192)
        if all(prior_proof.get(k)==v for k,v in identity.items()):
            return True
    except (OSError,ValueError,TypeError):
        pass
    try:
        proc = subprocess.run([sys.executable,"-B",str(repo/"scripts/check_environment.py"),
            "--require-cuda","--strict"],cwd=repo,capture_output=True,timeout=30,check=False)
    except (OSError,subprocess.TimeoutExpired):
        return False
    if proc.returncode != 0:
        return False
    write_private_json(path,identity | {"validated_at":now.isoformat()})
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--packet-size", type=int, default=4)
    parser.add_argument("--work-seconds", type=int, default=150)
    parser.add_argument("--lane", choices=("rank_close", "rank_retained", "opening", "reconstruction", "close_exact"),
                        help="run just one offline lane in this quantum (otherwise scheduled)")
    args = parser.parse_args()
    if not 1 <= args.packet_size <= 32:
        parser.error("packet-size must be in 1..32")
    if not 1 <= args.work_seconds <= 180:
        parser.error("work-seconds must be in 1..180")
    now = datetime.now(ZoneInfo("Asia/Taipei"))
    # Leave the complete service timeout plus stop allowance before 07:35.
    if time(7, 29) <= now.time() < time(14, 30):
        print('{"status":"priority_window"}', flush=True)
        return 0
    repo = Path(__file__).resolve().parents[1]
    root = attribution_root(repo)
    if root.resolve() != root:
        raise RuntimeError("score attribution state must not be redirected")
    # Don't hash the entire release or import the model every five minutes if
    # nobody has published usable evidence. Revalidate after admission below.
    started = perf_counter()
    lane = args.lane or _scheduled_lane(now)
    retirement = root / "close_retiring"
    from stockagent.live.tw_signal_versions import archive_opening_links, pending_opening_links, retire_superseded_closes
    spools = list(pending_opening_links(repo))
    if (not next(captured_revisions(root), None) and not next(retirement.glob("*/*.json"), None) and not spools
            and not next((root/"revisions").glob("*/*/*/input.json"),None)
            and not next((root/"close_latest").glob("*.json"),None)):
        print('{"status":"no_captured_inputs"}', flush=True)
        return 0
    frozen = os.getenv("STOCKAGENT_SCORE_REQUIRE_FROZEN") == "1"
    if frozen:
        receipt = os.getenv("STOCKAGENT_SERVICE_CODE_RELEASE")
        if not receipt:
            print('{"status":"missing_pinned_producer_release"}', flush=True)
            return 1
        from stockagent.live.service_code_release import verify_mounted_source

        # The study needs the same code mounts only, never Discord credentials
        # or writable account mounts. Checkpoint/config reads are fenced again.
        verify_mounted_source(Path(receipt), repo, os.getpid(), role="public")
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (root / ".worker.lock").open("a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('{"status":"worker_busy"}', flush=True)
            return 0
        if time(7, 29) <= datetime.now(ZoneInfo("Asia/Taipei")).time() < time(14, 30):
            print('{"status":"priority_window"}', flush=True)
            return 0
        retired, retirement_errors = 0, {}
        from stockagent.live.score_capture_recovery import recover_capture_headers
        recovered_headers = recover_capture_headers(root, deadline=started+min(3.,args.work_seconds/5))
        from stockagent.live.score_reference_inputs import retain_close_references
        markets={p.stem for p in (root/"close_latest").glob("*.json") if not p.is_symlink()}
        for market in sorted(markets):
            try:
                retain_close_references(root,market)
                retired += retire_superseded_closes(root, market)
            except (OSError, KeyError, ValueError, TypeError, RuntimeError) as error:
                retirement_errors[market] = type(error).__name__
        compacted = 0
        for market in spools:
            if perf_counter()-started >= args.work_seconds:
                break
            try:
                compacted += archive_opening_links(root,market,limit=32)
            except (OSError, KeyError, ValueError, TypeError) as error:
                retirement_errors[market] = type(error).__name__
        headers = list(captured_revisions(root))
        if not headers:
            print(json.dumps({"status":"no_captured_inputs","retired_close_versions":retired,"compacted_versions":compacted,
                              "recovered_capture_headers":recovered_headers,"retirement_errors":retirement_errors}), flush=True)
            return int(bool(retirement_errors))
        if frozen and not _cuda_preflight(
                repo,root,now=datetime.now(ZoneInfo("Asia/Taipei")),receipt=receipt):
            print('{"status":"cuda_preflight_not_admitted"}', flush=True)
            return 1
        from stockagent.live.score_attribution_worker import (interrupted_current_opening_rank, outside_priority_window, run_available_packets,
            verify_close_head_scores, verify_recent_opening_scores, verify_reference_scores)
        from stockagent.live.score_input_backfill import verify_reconstructions

        reserve_inputs = _InputReservations(root, lease) if frozen else None
        deadline = started + args.work_seconds
        now_taipei = lambda: datetime.now(ZoneInfo("Asia/Taipei"))
        result = {"status": "time_budget", "errors": 0}
        open_proofs, close_proofs, reference_proofs, rebuilt = {}, {}, {}, {}
        def verify_retained(until):
            if perf_counter() < until and outside_priority_window(now_taipei()):
                _merge_proof_counts(reference_proofs, verify_reference_scores(root, headers,
                    phases=("preopen", "futures_preopen"), deadline=until))
        if perf_counter() < deadline:
            if lane == "opening":
                # Bounded share for retained reference heads; no waits for
                # SHAP, no compute in the trading window or a second GPU owner.
                t = perf_counter()
                verify_retained(t + max(0., deadline - t) / 3)
                open_proofs = verify_recent_opening_scores(root, headers, deadline=deadline)
                if reference_proofs and all(set(states) <= {"verified"} for states in reference_proofs.values()):
                    verify_retained(deadline)  # owed reference work after the formal opening inventory is checked
                result["status"] = "observed"
            elif lane == "reconstruction":
                rebuilt = verify_reconstructions(root, deadline=deadline,
                    allowed=lambda: outside_priority_window(now_taipei()))
                verify_retained(deadline)  # never leave spare historical-verification time idle
                result["status"] = "observed"
            else:
                if lane == "close_exact":
                    close_proofs = verify_close_head_scores(root, headers, deadline=deadline)
                    verify_retained(deadline)  # close vector has first claim; rank_close retains its own slot
                    result["status"] = "observed"
                if perf_counter() < deadline:
                    result = run_available_packets(root, batch=args.packet_size, headers=headers,
                        seconds=max(0., deadline - perf_counter()), prefer_close=lane in {"rank_close", "close_exact"},
                        prefer_opening=lane == "rank_retained", reserve_inputs=reserve_inputs)
        # Source verification always goes first. When it ended in seconds with
        # no remaining work, don't waste another cold GPU window or deduct time
        # from the separately guaranteed general-rank rotation. Do not start a
        # large cold input in a short tail (the measured half-slice made no
        # durable progress on some 14k-feature revisions).
        if (lane in {"opening","reconstruction"} and not open_proofs and not rebuilt
                and all(set(v) <= {"verified"} for v in reference_proofs.values())
                and deadline - perf_counter() >= 90 and outside_priority_window(now_taipei())
                and interrupted_current_opening_rank(root, headers)):
            spare = run_available_packets(root, batch=args.packet_size, headers=headers, seconds=max(0., deadline - perf_counter()),
                                          prefer_opening=True, spare_current=True, reserve_inputs=reserve_inputs)
            result["spare_current_rank"] = spare
            result["errors"] += spare["errors"]
        if reserve_inputs is not None:
            result["prepared_input_memory"] = reserve_inputs.summary()
        result.update(retired_close_versions=retired, compacted_versions=compacted,
                      recovered_capture_headers=recovered_headers, retirement_errors=retirement_errors,
                      opening_score_proofs=open_proofs,close_score_proofs=close_proofs,
                      retained_reference_score_proofs=reference_proofs,
                      reconstruction_score_comparisons=rebuilt,
                      lane=lane, elapsed_s=round(perf_counter()-started,3),
                      budget_exhausted=perf_counter()>=deadline)
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":")), flush=True)
        return int(bool(result.get("errors") or retirement_errors))


if __name__ == "__main__":
    raise SystemExit(main())
