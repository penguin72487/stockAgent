"""Minute observer and public allowlist for the fixed local SQLite repack."""

import json
import math
import time
from pathlib import Path

CONTRACT = "stockagent.sqlite_compaction_progress.v1"
LABELS = {
    "finmind-free-state-c368b1aca9d7": "FinMind 流量紀錄",
    "finmind-free-state-4dff4c1b107c": "FinMind 補充佇列",
    "finmind-free-state-d72f569f8b42": "FinMind 更新觀測",
    "finmind-free-state-743680a7ff0d": "FinMind Sponsor 佇列",
    "news-fulltext-local-state-805f3ca341f5": "新聞原文佇列",
    "tej-research-state-805f3ca341f5": "TEJ 研究佇列",
    "finlab-research-state-c95d68df8f7b": "FinLab 市場索引",
    "local-taifex-public-history-state-08ba77575f63": "期交所公開歷史佇列",
    "taifex-rule-history-state-e9e204e31aa0": "期交所規則歷史佇列",
}
STATES = {
    "checking_original",
    "waiting",
    "encoding",
    "checking_successor",
    "complete",
    "unobserved",
}
REASONS = {
    "D_capacity",
    "E_capacity",
    "owner_busy",
    "reader_rollout",
    "retry",
    "source_identity",
    "protected",
    "unobserved",
}


def _read(path):
    try:
        if path.is_symlink() or path.stat().st_size > 8 * 1024**2:
            return {}
        v = json.loads(path.read_bytes())
        return v if isinstance(v, dict) else {}
    except (ValueError, OSError):
        return {}


def _num(n):
    return (
        n if type(n) in (int, float) and 0 <= n < 2**53 and math.isfinite(n) else None
    )


def _stamp(t):
    return t if _num(t) is not None and 1000000000 <= t <= 4102444800 else None


def public(value):
    if not isinstance(value, dict) or value.get("contract") != CONTRACT:
        return None
    source = value.get("members")
    if not isinstance(source, list) or len(source) != len(LABELS):
        return None
    rows = []
    for r in source:
        if (
            not isinstance(r, dict)
            or r.get("dataset") not in LABELS
            or r.get("state") not in STATES
        ):
            return None
        row = {
            "dataset": r["dataset"],
            "label": LABELS[r["dataset"]],
            "state": r["state"],
            "reason": r.get("reason") if r.get("reason") in REASONS else None,
            "old_verified": r.get("old_verified") is True,
            "new_verified": r.get("new_verified") is True,
        }
        if (
            row["new_verified"] != (row["state"] == "complete")
            or row["new_verified"]
            and not row["old_verified"]
        ):
            return None
        for k in (
            "expected_bytes",
            "verified_files",
            "new_encoded_bytes",
            "whole_frame_bytes",
            "avoided_encoded_bytes",
            "reclaimed_D_bytes",
            "work_seconds",
            "processed_bytes",
            "phase_bytes",
            "codec",
        ):
            row[k] = _num(r.get(k))
        for k in ("completed_at_epoch", "retry_at_epoch", "stage_eta_epoch"):
            row[k] = _stamp(r.get(k))
        rows.append(row)
    if len({r["dataset"] for r in rows}) != len(LABELS):
        return None
    out = {"contract": CONTRACT, "members": rows, "interval_seconds": 60}
    for k in (
        "D_available",
        "D_reserve",
        "E_remaining_bytes",
        "E_remaining_objects",
        "smallest_E_object_bytes",
        "pending_returns",
        "D_priority_reserved",
        "D_census_candidates",
        "D_census_candidate_bytes",
        "D_reference_protected_objects",
        "D_reclaimed_bytes",
        "D_all_measured_unlinks_bytes",
        "D_unmeasured_unlinks",
        "benchmark_reclaimed_bytes",
        "E_rate_low",
        "E_rate_high",
        "E_transfer_min_seconds",
        "E_transfer_max_seconds",
        "verification_work_seconds",
    ):
        out[k] = _num(value.get(k))
    for k in (
        "observed_at_epoch",
        "complete_eta_epoch",
        "all_committed_epoch",
        "retention_checked_at_epoch",
        "D_meter_started_epoch",
        "D_census_epoch",
    ):
        out[k] = _stamp(value.get(k))
    if out["observed_at_epoch"] is None:
        return None
    return out


def collect(workspace, placement_state, *, now=None):
    from stockagent.data_sync import frozen_sqlite_compaction as fixed
    from stockagent.data_sync.frozen_sqlite_retirement import measured_totals
    from stockagent.data_sync.packed_archive_headroom import D_RESERVE_BYTES
    from stockagent.data_sync.packed_object_placement import AUTHORITY
    from shutil import disk_usage

    now = time.time() if now is None else now
    state = placement_state / "frozen-sqlite"
    reachability = _read(state / "cohort-retirement.json")
    audited = {
        e.get("dataset"): e
        for e in reachability.get("entries", [])
        if isinstance(e, dict)
        and e.get("decision") == "retained_fixed_version_reference"
        and e.get("dataset") in LABELS
    }
    measured = measured_totals(state) or {}
    qroot = workspace / "migration/source-local-exact-repack"
    queue = _read(qroot / "queue-status.json")
    by_id = {
        (x.get("dataset"), x.get("expected_manifest_sha256")): x
        for x in queue.get("entries", [])
        if isinstance(x, dict)
    }
    returns = _read(placement_state / "workspace-headroom.json")
    census = _read(state / "D-manifest-inquiry.json")
    if (census.get("contract") != "stockagent.fixed_D_manifest_orphan_inquiry.v1"
            or census.get("retirement_authorized_by_this_audit") is not False):
        census = {}
    calibration = _read(placement_state / "workspace-headroom-calibration.json")
    free = disk_usage(AUTHORITY).free
    turn = _read(state / "turn.json")
    rows = []
    for name, item in fixed.members().items():
        sha = item["manifest_sha256"]
        old = _read(state / (sha + ".verified.json"))
        old_ok = (
            old.get("contract") == fixed.CONTRACT + ".verified"
            and old.get("manifest_sha256") == sha
            and old.get("snapshot_id") == item["snapshot_id"]
            and old.get("dataset") == name
        )
        receipt = _read(qroot / name / ("compact-" + sha + ".json"))
        new_digest = receipt.get("new_reconstructed_sha256")
        new = (
            _read(state / (new_digest + ".verified.json"))
            if isinstance(new_digest, str)
            and len(new_digest) == 64
            and all(c in "0123456789abcdef" for c in new_digest)
            else {}
        )
        new_ok = bool(
            old_ok
            and new
            and receipt.get("old_reconstructed_sha256") == sha
            and receipt.get("old_release_removed") is False
            and receipt.get("contract") == "stockagent.frozen_sqlite_compaction.v1"
            and receipt.get("dataset") == name
            and new.get("contract") == fixed.CONTRACT + ".verified"
            and new.get("dataset") == name
            and new.get("manifest_sha256")
            == receipt.get("manifest_sha256")
            == new_digest
            and new.get("logical_bytes") == old["logical_bytes"]
            and new.get("files") == old["files"]
        )
        queue_item = by_id.get((name, sha), {})
        activity = _read(state / (sha + ".activity.json"))
        active = False
        if type(activity.get("pid")) is int:
            active = Path("/proc", str(activity["pid"])).exists()
        phase = (
            "complete"
            if new_ok
            else "checking_original"
            if active and not old_ok
            else "encoding"
            if queue_item.get("state") == "running"
            else "waiting"
            if old_ok or queue_item
            else "unobserved"
        )
        reason = None
        if phase in ("waiting", "unobserved"):
            reason = (
                "D_capacity"
                if free - D_RESERVE_BYTES
                < item.get("measured_delta_bytes", 0) + 1024**2
                else {
                    "workspace_capacity": "E_capacity",
                    "frozen_D_capacity": "D_capacity",
                    "repack_reader_rollout": "reader_rollout",
                    "d_e_owner_busy": "owner_busy",
                    "repack_retirement_turn": "owner_busy",
                    "repack_source_integrity": "source_identity",
                    "source_head_advanced": "source_identity",
                }.get(
                    queue_item.get("reason"),
                    "retry" if queue_item.get("reason") else None,
                )
            )
        work = _read(state / (sha + ".work.json"))
        total = processed = eta = None
        if (
            not new_ok
            and work.get("manifest_sha256") == sha
            and _num(work.get("observed_at_epoch"))
            and 0 <= now - work["observed_at_epoch"] <= 180
            and type(work.get("pid")) is int
        ):
            try:
                if fixed._process_identity(work["pid"]) == work.get(
                    "process"
                ) and work.get("phase") in ("encoding", "checking_successor"):
                    phase, reason = work["phase"], None
                    processed, total = (
                        _num(work.get("processed_bytes")),
                        _num(work.get("total_bytes")),
                    )
                    if (
                        processed
                        and total
                        and processed < total
                        and work["observed_at_epoch"] > work["started_at_epoch"]
                    ):
                        projected = (
                            work["started_at_epoch"]
                            + (work["observed_at_epoch"] - work["started_at_epoch"])
                            * total
                            / processed
                        )
                        if projected > now:
                            eta = projected
            except (OSError, ValueError, KeyError, TypeError):
                pass
        if (
            not new_ok
            and old_ok
            and turn.get("manifest_sha256") == sha
            and _num(turn.get("at"))
            and 0 <= now - turn["at"] <= 15
        ):
            phase, reason = "waiting", "owner_busy"
        stats = (
            (
                _num(receipt.get("full_frame_encoded_bytes")),
                _num(receipt.get("committed_new_encoded_bytes")),
            )
            if new_ok
            else (None, None)
        )
        rows.append(
            {
                "dataset": name,
                "state": phase,
                "reason": reason,
                "old_verified": old_ok,
                "new_verified": new_ok,
                "expected_bytes": old.get("logical_bytes") if old_ok else None,
                "verified_files": old.get("files") if old_ok else None,
                "new_encoded_bytes": stats[1],
                "whole_frame_bytes": stats[0],
                "codec": receipt.get("codec_schema") if new_ok else None,
                "avoided_encoded_bytes": max(0, stats[0] - stats[1])
                if None not in stats
                else None,
                "work_seconds": max(
                    0, old["verified_at_epoch"] - old["started_at_epoch"]
                )
                if old_ok
                else None,
                "phase_bytes": total,
                "processed_bytes": processed,
                "stage_eta_epoch": eta,
                "completed_at_epoch": new.get("verified_at_epoch") if new_ok else None,
                "retry_at_epoch": queue_item.get("retry_after_epoch"),
                "reclaimed_D_bytes": audited.get(name, {}).get(
                    "reclaimed_D_allocated_bytes"
                ),
            }
        )
    remaining = _num(returns.get("remaining_archive_bytes"))
    low = _num(calibration.get("low_bytes_per_second"))
    high = _num(calibration.get("high_bytes_per_second"))
    if (
        calibration.get("requested_at_epoch") != returns.get("requested_at_epoch")
        or not low
        or not high
        or high < low
        or abs(now - (calibration.get("observed_at_epoch") or 0)) > 86400
    ):
        low = high = None
    complete = all(r["new_verified"] for r in rows)
    benchmark = _read(state / "bootstrap-benchmark.json")
    result = {
        "contract": CONTRACT,
        "members": rows,
        "observed_at_epoch": now,
        "D_available": free,
        "D_reserve": D_RESERVE_BYTES,
        "E_remaining_bytes": remaining,
        "E_remaining_objects": returns.get("remaining_archive_objects"),
        "smallest_E_object_bytes": returns.get("smallest_remaining_object_bytes"),
        "pending_returns": returns.get("pending_returns"),
        "D_priority_reserved": returns.get("prepared_D_install_reserved_bytes"),
        "D_census_candidates": census.get("candidates"),
        "D_census_candidate_bytes": census.get("logical_bytes"),
        "D_census_epoch": census.get("observed_at_epoch"),
        "D_reference_protected_objects": sum(r["old_verified"] for r in rows),
        "D_reclaimed_bytes": sum(
            e["reclaimed_D_allocated_bytes"] for e in audited.values()
        )
        if len(audited) == len(rows)
        else None,
        "retention_checked_at_epoch": reachability.get("observed_at_epoch")
        if len(audited) == len(rows)
        else None,
        "D_all_measured_unlinks_bytes": measured.get("bytes"),
        "D_unmeasured_unlinks": measured.get("unmeasured"),
        "D_meter_started_epoch": measured.get("first_at"),
        "benchmark_reclaimed_bytes": benchmark.get(
            "reclaimed_benchmark_D_allocated_bytes"
        ),
        "E_rate_low": low,
        "E_rate_high": high,
        "E_transfer_min_seconds": math.ceil(remaining / high)
        if remaining is not None and high
        else None,
        "E_transfer_max_seconds": math.ceil(remaining / low)
        if remaining is not None and low
        else None,
        "all_committed_epoch": max(r["completed_at_epoch"] for r in rows)
        if complete
        else None,
        "complete_eta_epoch": None,
    }
    if all(r["old_verified"] for r in rows):
        result["verification_work_seconds"] = math.ceil(
            sum(r["work_seconds"] for r in rows if not r["new_verified"])
        )
    if complete and remaining == 0:
        result["complete_eta_epoch"] = returns.get("observed_at_epoch")
    elif (
        complete
        and remaining is not None
        and low
        and free - D_RESERVE_BYTES >= remaining
        and returns.get("state") == "returning"
    ):
        result["complete_eta_epoch"] = now + remaining / low
    return public(result)
