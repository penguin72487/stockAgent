"""Give the scheduled TW source owner one typed, read-only capacity decision."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Mapping
from zoneinfo import ZoneInfo

from stockagent.data_sync.cache_capacity import acquisition_dispatch_status


TAIPEI = ZoneInfo("Asia/Taipei")
CONTRACT = "tw_public_source_publication_capacity_v1"
REASONS = {"physical_backing_reserve": "physical_free_bytes",
           "filesystem_reserve": "available_bytes"}


def _shortfall(proof: Mapping) -> tuple[int, int] | None:
    field = REASONS.get(proof.get("reason")) if isinstance(proof.get("reason"), str) else None
    if not field or proof.get("state") != "deferred":
        return None
    free = proof.get(field)
    required = proof.get("required_bytes")
    if type(free) is not int or type(required) is not int or not 0 <= free < required:
        return None
    return free, required


def publication_capacity_deferral(root: Path, *, observed: datetime, probe=None) -> dict | None:
    """Only a proven shortage skips the expensive publication attempt.

    Not an allocation permit: succeeding requests/writes still use their own
    existing admission. An inconclusive sample is not a proof of shortage and
    must not suppress the normal owner's diagnostics.
    """
    try:
        proof = (probe or acquisition_dispatch_status)(root)
    except (OSError, ValueError, RuntimeError):
        return None
    if not isinstance(proof, Mapping):
        return None
    shortage = _shortfall(proof)
    if shortage is None:
        return None
    return {
        "contract": CONTRACT, "state": "deferred", "reason": proof["reason"],
        "observed_at_taipei": observed.astimezone(TAIPEI).isoformat(),
        "path": str(root), "free_bytes": shortage[0], "required_bytes": shortage[1],
        "publication_attempted": False, "provider_calls": 0, "data_paths_removed": 0,
    }


def read_capacity_deferral(gate: Mapping, *, observed: datetime) -> dict | None:
    """A dated blocked attempt is a diagnosis, never readiness or today's data."""
    proof = gate.get("publication_capacity")
    if (gate.get("status") != "waiting_publication_capacity" or not isinstance(proof, dict)
            or proof.get("contract") != CONTRACT or proof.get("state") != "deferred"
            or proof.get("publication_attempted") is not False
            or not isinstance(proof.get("reason"), str) or proof["reason"] not in REASONS):
        return None
    try:
        when = datetime.fromisoformat(proof["observed_at_taipei"])
    except (KeyError, TypeError, ValueError):
        return None
    if (when.utcoffset() is None or when > observed
            or when.astimezone(TAIPEI).date() != observed.astimezone(TAIPEI).date()):
        return None
    free, required = proof.get("free_bytes"), proof.get("required_bytes")
    if type(free) is not int or type(required) is not int or not 0 <= free < required:
        return None
    return proof
