"""Lightweight dependency routing shared by TW validation and event scheduling.

These receipts describe inputs, not proof that a generation is valid. The
canonical validator still checks their content, coverage and causal dates.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from datetime import datetime
from math import isfinite
from typing import Any, Iterator
from zoneinfo import ZoneInfo


DERIVED_INPUT_RECEIPTS: dict[str, tuple[str, tuple[str, ...]]] = {
    "corporate_action_reference": (
        "tw_corporate_action_reference.summary.json",
        ("source_receipts",),
    ),
    "stock_panel": (
        "stocks/official_symbol_build_summary.json",
        (
            "source_receipts",
            "fallback_source_receipts",
            "legacy_source_receipts",
            "lifecycle_source_receipts",
            "session_calendar_receipt",
            "session_calendar_summary_receipt",
        ),
    ),
    "corporate_action_entitlements": (
        "tw_corporate_action_entitlements.summary.json",
        ("reference_receipt", "universe_receipt", "raw_receipt_manifest"),
    ),
    "public_features": (
        "features/tw_public_stock_daily.summary.json",
        ("source_receipts",),
    ),
}


def _timestamp(value: object) -> datetime | None:
    # Event receipts are written with an explicit offset by the source owner.
    if not isinstance(value, str):
        return None
    try:
        stamp = datetime.fromisoformat(value)
        return stamp if stamp.utcoffset() is not None else None
    except (OverflowError, ValueError):
        return None


def event_monitor_age_seconds(receipt: Mapping, *, observed: datetime) -> float | None:
    updated = _timestamp(receipt.get("updated_at_taipei")) if isinstance(receipt, Mapping) else None
    if updated is None or observed.utcoffset() is None:
        return None
    # Keep a negative age: clipping to zero silently admits future evidence.
    return (observed - updated).total_seconds()


def matched_source_names(names: object, expected: Collection[str]) -> bool:
    return (isinstance(names, (list, tuple)) and len(names) == len(expected)
            and all(isinstance(name, str) for name in names) and set(names) == set(expected))


def _count_is(value: object, expected: int) -> bool:
    # JSON booleans, floats, numeric strings and absent fields are not source counts.
    return type(value) is int and value == expected


def _version(value: object) -> bool:
    # Versions are opaque (not all supported receipts use the same digest).
    return isinstance(value, str) and bool(value.strip())


def event_monitor_errors(receipt: Mapping, *, expected: Collection[str],
                         observed: datetime, max_age_seconds: float = 180) -> list[str]:
    """Validate the event owner's exact roster and evidence, without reading any files.

    An observed change is not a downloaded/applied revision. A named change
    deferred under the source owner's active opening freeze does not invalidate
    the *previously applied* version. An effective failed probe remains blocking;
    an explicitly proven replacement for a failed shadow endpoint does not.
    This does not certify the derived panel or the daily model-safety audit.
    """
    if not isinstance(receipt, Mapping):
        return ["event_receipt"]
    roster = frozenset(expected)
    if not roster or len(roster) != len(expected) or not all(isinstance(n, str) and n for n in roster):
        return ["expected_dataset_names"]
    registry = receipt.get("registry")
    observed_rows = receipt.get("datasets")
    rows = observed_rows if isinstance(observed_rows, Mapping) else {}
    registry_names = ([row.get("dataset") if isinstance(row, Mapping) else None for row in registry]
                      if isinstance(registry, list) else None)
    age = event_monitor_age_seconds(receipt, observed=observed)
    checks = {
        "registered_dataset_names": matched_source_names(registry_names, roster),
        "observed_dataset_names": set(rows) == roster and all(
            isinstance(row, Mapping) and row.get("dataset", name) == name
            and _version(row.get("observed_version")) for name, row in rows.items()),
        "status": receipt.get("status") == "ok",
        "coverage_complete": receipt.get("coverage_complete") is True,
        **{name: _count_is(receipt.get(name), len(roster)) for name in (
            "registered_dataset_count", "monitored_dataset_count", "observed_dataset_count")},
        "failed_probe_count": _count_is(receipt.get("failed_probe_count"), 0),
        "blocking_unapplied_event_count": _count_is(
            receipt.get("blocking_unapplied_event_count", receipt.get("unapplied_event_count")), 0),
        "heartbeat_age_seconds": age is not None and isfinite(max_age_seconds) and 0 <= age <= max_age_seconds,
    }
    if checks["observed_dataset_names"]:
        checks["applied_dataset_versions"] = all(_version(row.get("applied_version")) for row in rows.values())
        pending = {n for n, row in rows.items() if row.get("observed_version") != row.get("applied_version")}
        if "unapplied_event_count" in receipt:
            checks["unapplied_event_count"] = _count_is(receipt["unapplied_event_count"], len(pending))
        if "unapplied_event_datasets" in receipt:
            checks["unapplied_event_datasets"] = matched_source_names(receipt["unapplied_event_datasets"], pending)
        if pending:
            frozen = _timestamp(receipt.get("opening_revision_frozen_at_taipei"))
            until = _timestamp(receipt.get("opening_apply_deferred_until_taipei"))
            updated = _timestamp(receipt.get("updated_at_taipei"))
            checks["opening_apply_deferred_evidence"] = (
                receipt.get("opening_apply_deferred") is True
                and _count_is(receipt.get("opening_apply_deferred_count"), len(pending))
                and matched_source_names(receipt.get("opening_apply_deferred_datasets"), pending)
                and frozen is not None and updated is not None and until is not None and age is not None
                and frozen <= updated <= observed < until
                and frozen.astimezone(ZoneInfo("Asia/Taipei")).date() == until.astimezone(ZoneInfo("Asia/Taipei")).date())
        # The event authority already applies the configured shadow/replacement
        # policy. Only accept a raw failure as nonblocking with its named proof.
        raw_failed = {n for n, row in rows.items() if row.get("last_probe_status") == "failed"}
        if raw_failed:
            from downloader.download_tw_public_data import DAILY_SUPERSEDED_DATASETS

            approved = receipt.get("accepted_source_fallbacks")
            checks["accepted_source_fallbacks"] = (
                isinstance(approved, Mapping) and set(approved) == raw_failed
                and all(isinstance(other, str) and DAILY_SUPERSEDED_DATASETS.get(name) == other
                        and other in rows and rows[other].get("last_probe_status") == "ok"
                        and other not in pending
                        for name, other in approved.items()))
    for name in ("failed_probe_datasets", "blocking_unapplied_event_datasets"):
        if name in receipt:
            checks[name] = matched_source_names(receipt[name], ())
    return [name for name, ok in checks.items() if not ok]


def iter_input_receipts(
    summary: Mapping[str, Any], keys: tuple[str, ...]
) -> Iterator[tuple[str, Mapping[str, Any]]]:
    """Keep the existing validator's singleton/list and malformed-row rules."""

    for key in keys:
        payload = summary.get(key)
        if isinstance(payload, Mapping):
            yield key, payload
        elif isinstance(payload, list):
            for receipt in payload:
                if isinstance(receipt, Mapping):
                    yield key, receipt


def model_feature_receipt_exclusions(summary: Mapping[str, Any]) -> frozenset[str]:
    """Trust the read fence only for an output built by that exact reader."""
    recorded = summary.get("feature_implementation_sha256")
    if not isinstance(recorded, str) or len(recorded) != 64:
        return frozenset()
    from stockagent.data.tw_public_features import (
        _LOADED_FEATURE_IMPLEMENTATION_SHA256, _feature_implementation_sha256,
    )
    from stockagent.data.tw_public_incremental import proven_non_feature_sources

    if recorded == _LOADED_FEATURE_IMPLEMENTATION_SHA256 == _feature_implementation_sha256():
        return proven_non_feature_sources()
    return frozenset()


def feature_receipt_is_archive_only(receipt: Mapping, excluded: frozenset[str]) -> bool:
    name = receipt.get("name")
    # Exempt the declared top-level table only, not alternate paths, a
    # supplemental source, or a receipt of another artifact with the same name.
    return (isinstance(name, str) and name in excluded
            and receipt.get("path", name) == name)
