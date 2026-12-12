#!/usr/bin/env python3
"""Refresh the existing Bybit 00:05 training chain without a parallel fetch stack.

The registered collectors own raw ingestion. The Bybit build and publication
share their catalogued source lease; cross-venue reports have separate health.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
DOWNLOADER = ROOT / "downloader"
sys.path.insert(0, str(DOWNLOADER))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from artifact_io import atomic_write_json, sha256_file  # noqa: E402
from stockagent.data.partitioned_parquet import discover_sources, resolve_source  # noqa: E402
from stockagent.data.working_parquet import SourceWorkingCapacityDeferred  # noqa: E402
from scripts import publish_data_releases as releases  # noqa: E402
from scripts.bybit_refresh_inputs import materialization_input_signature as _input_signature  # noqa: E402

REFRESH_CONTRACT_VERSION = 6
SOURCE_BUSY_EXIT = 79
# Cooperative raw writers wait 180 seconds. Budget subprocess waits to leave
# cleanup room; metadata I/O/fsync is not covered by a hard wall-clock bound.
SOURCE_LEASE_SECONDS = 150.0
# Cover one intraday timer interval while waiting for the existing writer
# lease. This wait does not spend any part of the publication lease budget.
SOURCE_LOCK_WAIT_SECONDS = 60.0
PUBLICATION_STALL_SECONDS = 900.0
TRANSPORT_TIMEOUT_SECONDS = 300.0
BYBIT_WRITERS = frozenset({
    "download_bybit_perp_1m.py", "download_bybit_perp_daily.py",
    "download_bybit_funding_history.py", "materialize_bybit_perpetual_daily.py",
    "build_bybit_crypto_public_daily_features.py", "build_bybit_venue_daily_features.py",
})

RAW_WRITERS = {
    "download_bybit_perp_1m.py",
    "download_bybit_perp_daily.py",
    "download_binance_perp_1m.py",
    "download_binance_perp_15m.py",
    "download_okx_perp_1m.py",
    "download_okx_perp_daily.py",
    "okx_historical_features.py",
    "download_bybit_funding_history.py",
    "materialize_bybit_perpetual_daily.py",
    "build_bybit_crypto_public_daily_features.py",
    "build_bybit_venue_daily_features.py",
    "download_free_public_context.py",
    "download_crypto_etf_history.py",
    "download_fred_crypto_macro_vintages.py",
    "download_coinmetrics_community.py",
    "download_crypto_keyed_context.py",
}
SOURCE_SUMMARIES = (
    "data_bybit/1m/download_summary.json",
    "data_binance/1m/download_summary.json",
    "data_okx/1m/download_summary.json",
    "data_okx/download_summary.json",
    "data_free_public/download_summary.json",
    "data_fred_crypto_macro/download_summary.json",
    "data_crypto_etf/download_summary.json",
    "data_coinmetrics_community/download_summary.json",
    "data_crypto_reference/download_summary.json",
)


def source_signatures(names: tuple[str, ...] = SOURCE_SUMMARIES) -> dict[str, list[int] | None]:
    signatures = {}
    for name in names:
        try:
            stat = (ROOT / name).stat()
            signatures[name] = [stat.st_mtime_ns, stat.st_size]
        except FileNotFoundError:
            signatures[name] = None
    return signatures


def materialization_input_signature(root: Path | None = None) -> dict[str, object]:
    """Use the same metadata guard as publication, alongside its byte audit."""
    return _input_signature(ROOT if root is None else root)


def _publication_result(path: Path, cold: Path | None = None) -> dict[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    rows = payload.get("published", [])
    if len(rows) != 1 or rows[0].get("dataset") != "bybit" or payload.get("skipped"):
        raise RuntimeError("publisher result does not identify one Bybit release")
    result = rows[0]
    digest = result.get("inventory_sha256")
    if (
        not result.get("snapshot_id") or not isinstance(digest, str)
        or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest)
    ):
        raise RuntimeError("publisher result lacks a snapshot ID or inventory digest")
    if cold is not None:
        from stockagent.data_sync.packed_snapshots import resolve_packed_snapshot_id
        release = resolve_packed_snapshot_id(cold, "bybit", result["snapshot_id"])
        inventory = release.manifest['archive']['inventory']
        from stockagent.data_sync.packed_snapshots import _read_object_path
        if (result.get('manifest_sha256') != release.manifest_sha256
                or result.get('source_files') != release.manifest['source']['files']
                or result.get('source_bytes') != release.manifest['source']['logical_bytes']
                or digest != inventory['sha256']
                or sha256_file(_read_object_path(cold, inventory['relpath'])) != digest):
            raise RuntimeError("fixed Bybit release differs from the publication receipt")
        result['fixed_manifest_and_inventory_verified'] = True
    return result


def expected_complete_date() -> str | None:
    path = ROOT / "data_bybit/1m/download_summary.json"
    if not path.is_file():
        return None
    raw_date = json.loads(path.read_text(encoding="utf-8")).get("end_date")
    if not raw_date:
        return None
    return min(
        date.fromisoformat(str(raw_date)[:10]),
        datetime.now(timezone.utc).date() - timedelta(days=1),
    ).isoformat()


def _funding_covers_closed_day(path: Path, day: str | None) -> bool:
    if not day:
        return False
    try:
        data = json.loads(path.read_bytes())
        observed = datetime.fromisoformat(data['snapshot_utc'])
        count = data['selected_symbols']
        return (observed.tzinfo is not None and date.fromisoformat(day) < observed.astimezone(timezone.utc).date()
                and observed <= datetime.now(timezone.utc) and type(count) is int and count > 0
                and data.get('completed_symbols') == count and data.get('failed_symbols') == 0)
    except (KeyError, OSError, TypeError, ValueError):
        return False


def _prepared_output_digest(output: Path) -> str:
    """Bind an accepted local build before lending a new lease to publication."""
    daily = ROOT / "data_bybit/perpetual_daily"
    public = ROOT / "data_bybit/public_features"
    digest = hashlib.sha256()
    for path in (
        daily / "materialize_summary.json",
        daily / "materialize_report.csv",
        daily / "symbols.csv",
        resolve_source(public / "bybit_venue_daily.parquet"),
        public / "bybit_venue_daily_summary.json",
        public / "bybit_venue_daily_quality.csv",
        output / "bybit/summary.json",
        *sorted(discover_sources(daily)),
    ):
        digest.update(json.dumps([str(path), sha256_file(path)], separators=(",", ":")).encode())
    return digest.hexdigest()


def _accepted_inventory(output: Path, *, upstream_capacity=None) -> dict[str, object]:
    inventory = json.loads((output / "bybit/summary.json").read_text(encoding="utf-8"))
    if not inventory["source_receipt_hashes_match"]:
        raise RuntimeError("public feature receipt hashes do not match")
    if not inventory["materialization_current_to_raw"]:
        if upstream_capacity:
            raise SourceWorkingCapacityDeferred(upstream_capacity)
        raise RuntimeError(
            "daily training table is behind last completed UTC day: "
            f"{inventory['daily_last_date']} < {inventory['expected_last_complete_training_date']}"
        )
    return inventory


def active_raw_writers(names: set[str] | frozenset[str] = RAW_WRITERS) -> list[str]:
    found: set[str] = set()
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit() or int(proc.name) == os.getpid():
            continue
        try:
            args = (proc / "cmdline").read_bytes().split(b"\0")
        except (OSError, PermissionError):
            continue
        for arg in args:
            name = Path(os.fsdecode(arg)).name
            if name in names:
                found.add(f"{proc.name}:{name}")
    return sorted(found)


def _bybit_source_entry() -> dict[str, object]:
    entry = next(
        item for item in releases._load_catalog(ROOT / "configs/data_sync/packed_datasets.json")
        if item["dataset"] == "bybit"
    )
    if not entry.get("source_coordination_lock"):
        raise RuntimeError("Bybit catalog source coordination lock is required")
    return entry


def _materialization_resume_evidence(attempt: dict[str, object]) -> dict[str, int] | None:
    """Retry a bounded local build only when this invocation made new outputs."""
    command = attempt.get("command")
    if (attempt.get("status") != "timed_out" or not isinstance(command, list)
            or len(command) < 2 or Path(command[1]).name != "materialize_bybit_perpetual_daily.py"):
        return None
    try:
        path = ROOT / "data_bybit/perpetual_daily/progress.json"
        progress = json.loads(path.read_bytes())
        if datetime.fromisoformat(progress["started_at_utc"]) < datetime.fromisoformat(attempt["started_at_utc"]):
            return None
        updated = progress["status_counts"].get("updated", 0)
        attempted, total = progress["current"], progress["total"]
        if progress["unit"] == "symbol" and all(type(n) is int for n in (updated, attempted, total)):
            if 0 < updated <= attempted <= total:
                return {"updated": updated, "attempted": attempted, "total": total}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None
    return None


def _run_step_process(
    command: list[str], *, deadline: float | None, source_lock_fd: int | None,
    phase_receipt: Path | None = None,
    owned_process=None,
) -> None:
    remaining = None if deadline is None else deadline - time.monotonic()
    if remaining is not None and remaining <= 0:
        raise subprocess.TimeoutExpired(command, SOURCE_LEASE_SECONDS)
    process = owned_process if owned_process is not None else _launch_step(command, source_lock_fd)
    try:
        if phase_receipt is None:
            result = process.wait(timeout=remaining)
        else:
            last_phase = None
            last_progress = time.monotonic()
            while True:
                try:
                    result = process.wait(timeout=15)
                    break
                except subprocess.TimeoutExpired:
                    try:
                        phase = phase_receipt.stat().st_mtime_ns
                    except FileNotFoundError:
                        phase = None
                    if phase != last_phase:
                        last_phase, last_progress = phase, time.monotonic()
                    if time.monotonic() - last_progress >= PUBLICATION_STALL_SECONDS:
                        raise subprocess.TimeoutExpired(command, PUBLICATION_STALL_SECONDS) from None
        if result:
            raise subprocess.CalledProcessError(result, command)
    except BaseException:
        # Kill the whole owned session, not just its launcher. The inherited
        # source FD keeps the lease alive if a killed writer cannot yet exit.
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pass
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        process.wait(timeout=5)
        raise


def _launch_step(command, source_lock_fd):
    return subprocess.Popen(command, cwd=ROOT, start_new_session=True,
                            pass_fds=() if source_lock_fd is None else (source_lock_fd,))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--sync-root", default="/srv/stockagent-packed")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts/data_quality/crypto_training_latest")
    args = parser.parse_args()
    defer_scan = args.publish and (Path(args.sync_root) / ".stockagent-d-primary").is_file()
    background_publish = (args.publish and Path(args.sync_root).resolve() == Path('/srv/stockagent-packed')
                          and releases._public_cex_source(_bybit_source_entry(), Path(args.sync_root).resolve()) is not None)
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    lock_path = output / "refresh.lock"
    with lock_path.open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("crypto training refresh already running; deferred", flush=True)
            return 0
        previous_path = output / "refresh_receipt.json"
        previous = json.loads(previous_path.read_text(encoding="utf-8")) if previous_path.is_file() else {}
        receipt: dict[str, object] = {
            "refresh_contract_version": REFRESH_CONTRACT_VERSION,
            "started_at_utc": datetime.now(timezone.utc).isoformat(),
            "state": "running",
            "steps": [],
            "step_attempts": [],
            "core_state": "pending",
            "publication_state": "not_attempted",
            "transport_state": "not_attempted" if defer_scan else "not_required",
            "reports": [],
        }
        if previous.get("refresh_contract_version") == REFRESH_CONTRACT_VERSION and previous.get("publication_preparation"):
            receipt["publication_preparation"] = previous["publication_preparation"]

        def save() -> None:
            atomic_write_json(output / "refresh_receipt.json", receipt)

        def defer_for_raw_writer(writers: list[str]) -> None:
            receipt.update(
                state="deferred_raw_writer",
                core_state="deferred",
                active_writers=writers,
                finished_at_utc=datetime.now(timezone.utc).isoformat(),
            )
            save()
            print(json.dumps(receipt, ensure_ascii=False), flush=True)

        def defer_for_source_change(before: dict[str, object], after: dict[str, object]) -> None:
            receipt.update(
                state="deferred_source_changed",
                core_state="deferred",
                input_signature_before=before,
                input_signature_after=after,
                finished_at_utc=datetime.now(timezone.utc).isoformat(),
            )
            save()
            print(json.dumps(receipt, ensure_ascii=False), flush=True)

        def run_timed_step(
            command: list[str], *, deadline: float | None = None,
            source_lock_fd: int | None = None,
            phase_receipt: Path | None = None,
            owned_process=None,
        ) -> dict[str, object]:
            attempt: dict[str, object] = {
                "command": command,
                "started_at_utc": datetime.now(timezone.utc).isoformat(),
                "status": "running",
            }
            receipt["active_step"] = attempt
            save()
            step_started = time.monotonic()
            try:
                _run_step_process(command, deadline=deadline, source_lock_fd=source_lock_fd,
                                  **({'phase_receipt': phase_receipt} if phase_receipt is not None else {}),
                                  **({'owned_process': owned_process} if owned_process is not None else {}))
            except Exception as exc:
                capacity_wait = (isinstance(exc, subprocess.CalledProcessError) and exc.returncode == 75
                                 and Path(command[1]).name == "download_bybit_funding_history.py")
                attempt["status"] = "timed_out" if isinstance(exc, subprocess.TimeoutExpired) else "failed"
                if capacity_wait:
                    attempt["status"] = "capacity_deferred"
                attempt["error_type"] = type(exc).__name__
                attempt["elapsed_seconds"] = round(time.monotonic() - step_started, 3)
                receipt["step_attempts"].append(attempt)
                receipt.pop("active_step", None)
                save()
                if capacity_wait:
                    detail = {"state":"deferred","reason":"funding_writer_capacity"}
                    try:
                        proof = json.loads((ROOT / 'data_bybit/funding/acquisition_capacity.json').read_bytes())
                        if (proof.get('provider_calls') == 0 and proof.get('state') == 'capacity_deferred'
                                and datetime.fromisoformat(proof['observed_at_utc']) >= datetime.fromisoformat(attempt['started_at_utc'])):
                            detail = proof['admission']
                    except (OSError, ValueError, KeyError, TypeError):
                        pass
                    raise SourceWorkingCapacityDeferred(detail) from exc
                raise
            attempt["status"] = "process_completed"
            attempt["elapsed_seconds"] = round(time.monotonic() - step_started, 3)
            receipt["step_attempts"].append(attempt)
            receipt.pop("active_step", None)
            save()
            return attempt

        def already_current() -> bool:
            prior_inventory = previous.get("inventory_summary") or {}
            return (
                previous.get("state") == "completed"
                and previous.get("refresh_contract_version") == REFRESH_CONTRACT_VERSION
                and prior_inventory.get("materialization_current_to_raw")
                and prior_inventory.get("expected_last_complete_training_date")
                == expected_complete_date()
                and previous.get("source_signatures") == source_signatures()
                and previous.get("materialization_input_signature")
                == materialization_input_signature()
                and (not args.publish or previous.get("core_state") == "published")
            )
        core_steps = [
            [sys.executable, "downloader/download_bybit_funding_history.py", "--workers", "8"],
            [sys.executable, "downloader/materialize_bybit_perpetual_daily.py", "--execution-minute-utc", "5", "--workers", "8"],
            [sys.executable, "scripts/build_bybit_venue_daily_features.py"],
            [sys.executable, "scripts/report_crypto_training_features.py", "--output-dir", str(output / "bybit")],
        ]
        save()

        launched_publication = None

        def publication_command(inputs, source_lock_fd):
            result_path = output / f"publication-{uuid.uuid4().hex}.json"
            receipt.update(publication_state="attempting", publication_result_path=str(result_path))
            phase_receipt = None
            if background_publish:
                phase_receipt = result_path.with_suffix('.progress.json')
                receipt['publication_progress_path'] = str(phase_receipt)
            save()
            command = [
                sys.executable, "scripts/publish_data_releases.py", "publish", "bybit",
                "--sync-root", args.sync_root,
                "--expected-bybit-input-signature", json.dumps(inputs, sort_keys=True),
                "--result-receipt", str(result_path),
                *(["--defer-scan"] if defer_scan else []),
                *(["--source-lock-fd", str(source_lock_fd)] if source_lock_fd is not None else []),
                *(['--handoff-source-lock'] if background_publish else []),
            ]
            return command, result_path, phase_receipt

        def publish_build(inputs, *, deadline, source_lock_fd=None):
            if launched_publication is None:
                command, result_path, phase_receipt = publication_command(inputs, source_lock_fd)
                process = None
            else:
                command, result_path, phase_receipt, process = launched_publication
            try:
                attempt = run_timed_step(command, deadline=deadline, source_lock_fd=source_lock_fd,
                                         phase_receipt=phase_receipt, owned_process=process)
                result = (_publication_result(result_path, Path(args.sync_root)) if background_publish
                          else _publication_result(result_path))
                if defer_scan and result.get("scan_policy") != "durably_queued":
                    raise RuntimeError("publisher did not prove the requested durable scan queue")
            except Exception:
                # Commit may precede the result receipt. Reconcile the cold head on retry.
                receipt["publication_state"] = "outcome_unknown"
                raise
            receipt.update(publication_state="published", publication_result=result)
            receipt.pop("publication_preparation", None)
            receipt["steps"].append({"command": command,
                "completed_at_utc": datetime.now(timezone.utc).isoformat(),
                "elapsed_seconds": attempt["elapsed_seconds"]})

        def source_transaction() -> bool | None:
            nonlocal launched_publication
            with releases._source_coordination_lock(
                _bybit_source_entry(), wait_seconds=SOURCE_LOCK_WAIT_SECONDS,
            ) as source_lock_fd:
                # The native timer shares this lease. A standalone writer
                # may use only its dataset lock, so also check the live owner.
                busy = active_raw_writers(BYBIT_WRITERS)
                if busy:
                    defer_for_raw_writer(busy)
                    return None
                if already_current():
                    # The no-op decision needs the same source lease as a build.
                    receipt.update(
                        state="running", core_state=previous["core_state"],
                        publication_state=previous.get("publication_state", "not_attempted"),
                        publication_result=previous.get("publication_result"),
                        reused_previous_started_at_utc=previous.get("started_at_utc"),
                        inventory_summary=previous["inventory_summary"],
                        materialization_input_signature=previous["materialization_input_signature"],
                        source_signatures=previous["source_signatures"],
                        no_op=True,
                    )
                    save()
                    print("crypto training refresh already current for this UTC day", flush=True)
                    return True
                lease_started = time.monotonic()
                deadline = lease_started + SOURCE_LEASE_SECONDS
                receipt["source_lease_seconds"] = SOURCE_LEASE_SECONDS
                receipt["core_state"] = "running"
                materialization_inputs: dict[str, object] | None = None
                preparation = receipt.get("publication_preparation")
                resume_build = False
                if args.publish and isinstance(preparation, dict) and preparation.get("retry_pending") is True:
                    receipt["publication_preparation_retry_consumed"] = True
                    input_probe = materialization_input_signature()
                    if (preparation.get("inputs") == input_probe
                            and preparation.get("expected_complete_date") == expected_complete_date()):
                        try:
                            resume_build = preparation.get("output_sha256") == _prepared_output_digest(output)
                        except (OSError, ValueError):
                            pass  # Rebuild through the normal checks when any old proof is unavailable.
                    if resume_build:
                        materialization_inputs = input_probe
                        receipt["publication_reused_preparation"] = True
                    else:
                        receipt.pop("publication_preparation", None)
                for command in (() if resume_build else core_steps):
                    if receipt.get('upstream_capacity_deferred') and command != core_steps[-1]:
                        continue
                    busy = active_raw_writers(BYBIT_WRITERS)
                    if busy:
                        defer_for_raw_writer(busy)
                        return
                    if command[1].endswith("materialize_bybit_perpetual_daily.py"):
                        materialization_inputs = materialization_input_signature()
                    try:
                        attempt = run_timed_step(command, deadline=deadline, source_lock_fd=source_lock_fd)
                    except SourceWorkingCapacityDeferred as error:
                        if not (background_publish and command == core_steps[0] and
                                _funding_covers_closed_day(ROOT / 'data_bybit/funding/funding_summary.json', expected_complete_date())):
                            raise
                        # Publish exactly what is on disk. Recheck the existing
                        # training artifacts in the last step; do not attribute
                        # them to a fresh funding query or a new computation.
                        receipt['upstream_capacity_deferred'] = error.admission
                        receipt['publication_basis'] = 'existing_source_cohort'
                        materialization_inputs = materialization_input_signature()
                        continue
                    if materialization_inputs is not None:
                        current_inputs = materialization_input_signature()
                        if current_inputs != materialization_inputs:
                            defer_for_source_change(materialization_inputs, current_inputs)
                            return
                    receipt["steps"].append({
                        "command": command,
                        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
                        "elapsed_seconds": attempt["elapsed_seconds"],
                    })
                    save()
                inventory = _accepted_inventory(output, upstream_capacity=receipt.get('upstream_capacity_deferred'))
                if receipt.get('upstream_capacity_deferred') and (
                        not expected_complete_date() or inventory.get('expected_last_complete_training_date') != expected_complete_date()):
                    raise SourceWorkingCapacityDeferred(receipt['upstream_capacity_deferred'])
                busy = active_raw_writers(BYBIT_WRITERS)
                if busy:
                    defer_for_raw_writer(busy)
                    return
                current_inputs = materialization_input_signature()
                if current_inputs != materialization_inputs:
                    defer_for_source_change(materialization_inputs, current_inputs)
                    return
                if args.publish:
                    receipt.update(
                        publication_state="waiting_for_cold" if background_publish else "not_attempted",
                        publication_preparation={
                            "inputs": materialization_inputs,
                            "output_sha256": (preparation["output_sha256"] if resume_build
                                              else _prepared_output_digest(output)),
                            "expected_complete_date": expected_complete_date(),
                            "retry_pending": background_publish and not receipt.get('upstream_capacity_deferred'),
                        },
                    )
                    save()
                if args.publish and not background_publish:
                    publish_build(materialization_inputs, deadline=deadline, source_lock_fd=source_lock_fd)
                    current_inputs = materialization_input_signature()
                    if current_inputs != materialization_inputs:
                        receipt.update(
                            state="needs_reconciliation", core_state="needs_reconciliation",
                            input_signature_before=materialization_inputs,
                            input_signature_after=current_inputs,
                            finished_at_utc=datetime.now(timezone.utc).isoformat(),
                        )
                        save()
                        print(json.dumps(receipt, ensure_ascii=False), flush=True)
                        return
                receipt.update(
                    core_state="published" if args.publish and not background_publish else "ready",
                    core_finished_at_utc=datetime.now(timezone.utc).isoformat(),
                    **({'capture_input_signature': current_inputs} if receipt.get('upstream_capacity_deferred') else
                       {'materialization_input_signature': current_inputs}),
                    inventory_summary=inventory,
                    source_lease_elapsed_seconds=round(time.monotonic() - lease_started, 3),
                )
                save()
                if background_publish:
                    if time.monotonic() >= deadline - 20:
                        raise subprocess.TimeoutExpired('Bybit cold source capture', SOURCE_LEASE_SECONDS)
                    command, result_path, phase_receipt = publication_command(current_inputs, source_lock_fd)
                    launched_publication = command, result_path, phase_receipt, _launch_step(command, source_lock_fd)
                    # Exiting this context closes our OFD. The already-started
                    # publisher retains it only until it has frozen its controls.
            return True

        def drain_transport() -> None:
            if not defer_scan:
                return
            scan_path = output / f"transport-{uuid.uuid4().hex}.json"
            command = [
                sys.executable, "scripts/retry_packed_syncthing_scans.py",
                "--dataset", "bybit", "--receipt", str(scan_path),
                "--batch-object-paths",
            ]
            receipt.update(transport_state="scanning", transport_result_path=str(scan_path))
            save()
            try:
                attempt = run_timed_step(
                    command, deadline=time.monotonic() + TRANSPORT_TIMEOUT_SECONDS,
                )
                result = json.loads(scan_path.read_text(encoding="utf-8"))
                if not isinstance(result, dict) or result.get("dataset") != "bybit" or result.get("status") not in {
                    "scan_request_acknowledged", "concurrent_scan_completed", "idle_no_pending",
                }:
                    raise RuntimeError("scan receipt did not acknowledge the Bybit notification")
                policy = result.get("requested_scan_policy")
                if (
                    not isinstance(policy, dict)
                    or set(policy) != {"batch_object_paths"}
                    or policy["batch_object_paths"] is not True
                ):
                    raise RuntimeError("scan receipt did not confirm the requested batch policy")
                receipt["transport_result"] = result
                receipt["transport_state"] = (
                    "request_acknowledged" if result["status"] == "scan_request_acknowledged" else "no_pending"
                )
                receipt["steps"].append({"command": command, "elapsed_seconds": attempt["elapsed_seconds"]})
            except Exception as exc:
                # The immutable release is already committed. Transport failure
                # cannot revoke that proof or be labelled a source-lease timeout.
                receipt.update(transport_state="pending", transport_error=f"{type(exc).__name__}: {exc}")
            save()

        try:
            if not source_transaction():
                return SOURCE_BUSY_EXIT if receipt["state"] == "deferred_raw_writer" else 0
            # All source children are reaped, the owner context has closed its
            # descriptor, and this independent subprocess inherits no source FD.
            if background_publish and not receipt.get("no_op"):
                try:
                    publish_build(receipt.get('capture_input_signature') or receipt['materialization_input_signature'], deadline=None)
                except subprocess.TimeoutExpired:
                    receipt.update(state="deferred_cold_publication_stalled",
                                   finished_at_utc=datetime.now(timezone.utc).isoformat())
                    save()
                    print(json.dumps(receipt, ensure_ascii=False), flush=True)
                    return SOURCE_BUSY_EXIT
                except subprocess.CalledProcessError as exc:
                    if exc.returncode != 75:
                        raise
                    phase_path = Path(receipt['publication_progress_path'])
                    phase = json.loads(phase_path.read_bytes()) if phase_path.is_file() else {}
                    capacity_deferred = phase.get('stage') == 'capacity_deferred'
                    cold_turn = phase.get('stage') == 'waiting_D_publication_turn' and phase.get('retryable') is True
                    state, publication = ('capacity_deferred', 'waiting_for_capacity') if capacity_deferred else (
                        ('deferred_cold_publication_turn', 'waiting_for_cold_turn') if cold_turn else
                        ('deferred_cold_source_capture', 'waiting_for_cold'))
                    receipt.update(state=state, publication_state=publication,
                                   core_state='materialized' if receipt.get('publication_preparation') else 'deferred',
                                   finished_at_utc=datetime.now(timezone.utc).isoformat())
                    if capacity_deferred or cold_turn:
                        receipt['admission'] = phase
                    save()
                    print(json.dumps(receipt, ensure_ascii=False), flush=True)
                    return 75 if capacity_deferred else SOURCE_BUSY_EXIT
                receipt['core_state'] = 'published'
                save()
            drain_transport()
            if receipt.get('upstream_capacity_deferred'):
                receipt.update(state='capacity_deferred', core_state='published_existing_source',
                               admission=receipt['upstream_capacity_deferred'], finished_at_utc=datetime.now(timezone.utc).isoformat())
                save()
                return 75
            if receipt.get("no_op"):
                receipt.update(
                    state="completed_with_transport_pending" if receipt["transport_state"] == "pending" else "completed",
                    finished_at_utc=datetime.now(timezone.utc).isoformat(),
                )
                save()
                print(json.dumps(receipt, ensure_ascii=False), flush=True)
                return 0
            # These reports remain part of the service, but unrelated live
            # venues cannot invalidate a completed Bybit source transaction.
            reports = [
                ("coverage", RAW_WRITERS, SOURCE_SUMMARIES,
                 [sys.executable, "scripts/audit_crypto_historical_coverage.py", "--output-dir", str(output)]),
                ("okx", {"download_okx_perp_1m.py", "download_okx_perp_daily.py", "okx_historical_features.py"},
                 ("data_okx/1m/download_summary.json", "data_okx/download_summary.json"),
                 [sys.executable, "scripts/report_crypto_venue_1m_features.py", "okx", "--output-dir", str(output / "okx")]),
                ("binance", {"download_binance_perp_1m.py", "download_binance_perp_15m.py"},
                 ("data_binance/1m/download_summary.json",),
                 [sys.executable, "scripts/report_crypto_venue_1m_features.py", "binance", "--output-dir", str(output / "binance")]),
            ]
            for name, writers, sources, command in reports:
                report = {"name": name, "state": "running"}
                receipt["reports"].append(report)
                busy = active_raw_writers(writers)
                if busy:
                    report.update(state="deferred_raw_writer", active_writers=busy)
                    save()
                    continue
                before = source_signatures(sources)
                try:
                    attempt = run_timed_step(command)
                except Exception:
                    report["state"] = "failed"
                    raise
                busy = active_raw_writers(writers)
                report.update(
                    state="deferred_source_changed" if busy or source_signatures(sources) != before else "completed",
                    elapsed_seconds=attempt["elapsed_seconds"],
                    evidence="source_summary_metadata_and_writer_check",
                )
                receipt["steps"].append({"command": command, "elapsed_seconds": attempt["elapsed_seconds"]})
                save()
            receipt.update(
                state=("completed_with_transport_pending" if receipt["transport_state"] == "pending" else
                       "completed" if all(r["state"] == "completed" for r in receipt["reports"])
                       else "completed_with_report_deferrals"),
                finished_at_utc=datetime.now(timezone.utc).isoformat(),
                source_signatures=source_signatures(),
            )
        except SourceWorkingCapacityDeferred as error:
            receipt.update(state="capacity_deferred", core_state="deferred", admission=error.admission,
                           finished_at_utc=datetime.now(timezone.utc).isoformat())
        except releases.SourceCoordinationLockTimeout:
            receipt.update(state="deferred_source_lock", core_state="deferred", finished_at_utc=datetime.now(timezone.utc).isoformat())
        except subprocess.TimeoutExpired:
            receipt.update(
                state="deferred_source_lease_budget",
                core_state="publication_unknown" if receipt["publication_state"] == "outcome_unknown" else "deferred",
                finished_at_utc=datetime.now(timezone.utc).isoformat(),
            )
            # Completed files are committed per symbol. Let the raw writer
            # take the released lease before another bounded pass reuses them.
            attempts = receipt["step_attempts"]
            resume = _materialization_resume_evidence(attempts[-1]) if attempts else None
            if resume is not None:
                receipt["materialization_resume"] = resume
            if (receipt["publication_state"] == "outcome_unknown"
                    and receipt.get("publication_preparation") and not receipt.get("publication_preparation_retry_consumed")):
                # One new lease for this accepted build. If the publisher also
                # exhausts that lease, keep its receipt for the normal timer.
                receipt["publication_preparation"]["retry_pending"] = True
        except Exception as exc:
            if receipt["publication_state"] == "outcome_unknown":
                receipt["core_state"] = "publication_unknown"
            elif receipt["core_state"] in {"pending", "running"}:
                receipt["core_state"] = "failed"
            receipt.update(state="failed", finished_at_utc=datetime.now(timezone.utc).isoformat(), error=f"{type(exc).__name__}: {exc}")
            save()
            raise
        save()
        print(json.dumps(receipt, ensure_ascii=False), flush=True)
        if (receipt["state"] == "deferred_source_lock" or receipt.get("materialization_resume")
                or (receipt.get("publication_preparation") or {}).get("retry_pending")):
            return SOURCE_BUSY_EXIT
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
