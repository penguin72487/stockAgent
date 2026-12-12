"""One source receipt must mean the same thing to all unattended consumers."""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from downloader.download_tw_public_data import DAILY_SUPERSEDED_DATASETS, DEFAULT_DATASETS
from scripts import watch_tw_public_source_events as emitter
from stockagent.data.tw_public_source_receipts import event_monitor_age_seconds, event_monitor_errors


NOW = datetime(2026, 11, 30, 8, 31, tzinfo=ZoneInfo("Asia/Taipei"))
SHADOW, REPLACEMENT = next(iter(DAILY_SUPERSEDED_DATASETS.items()))
ROSTER = {SHADOW, REPLACEMENT}


def receipt(*, pending=False, shadow_failed=False):
    rows = {name: {"observed_version": "accepted-v1", "applied_version": "accepted-v1",
                   "last_probe_status": "ok", "last_download_status": "ok"} for name in ROSTER}
    state = {"registry": [{"dataset": name} for name in ROSTER], "datasets": rows}
    if shadow_failed:
        rows[SHADOW]["last_probe_status"] = "failed"
    if pending:
        rows[REPLACEMENT]["observed_version"] = "observed-v2"
        state.update(opening_apply_deferred_datasets=[REPLACEMENT],
                     opening_revision_frozen_at_taipei=(NOW-timedelta(minutes=5)).isoformat(),
                     opening_apply_deferred_until_taipei=NOW.replace(hour=9, minute=5).isoformat())
    # Exercise the real canonical emitter, including its shadow and freeze decisions.
    emitter._summarize_state(state, specs=[DEFAULT_DATASETS[name] for name in ROSTER],
                             changed=[], observed=NOW)
    return state


def errors(row, now=NOW, **kwargs):
    return event_monitor_errors(row, expected=ROSTER, observed=now, **kwargs)


def test_canonical_ordinary_frozen_and_shadow_receipts():
    assert errors(receipt()) == []
    frozen = receipt(pending=True)
    assert frozen["unapplied_event_count"] == 1 and frozen["blocking_unapplied_event_count"] == 0
    assert errors(frozen) == []
    assert errors(receipt(shadow_failed=True)) == []
    # A failed shadow whose replacement is not applied isn't a successful fallback.
    assert "failed_probe_count" in errors(receipt(pending=True, shadow_failed=True))


@pytest.mark.parametrize("field,value", [
    ("registry", [{"dataset": SHADOW}, {"dataset": SHADOW}]),
    ("registry", [{"dataset": SHADOW}, {"dataset": [REPLACEMENT]}]),
    ("registered_dataset_count", 2.0), ("monitored_dataset_count", "2"),
    ("observed_dataset_count", []), ("failed_probe_count", False),
    ("failed_probe_count", None), ("blocking_unapplied_event_count", {}),
    ("updated_at_taipei", NOW.replace(tzinfo=None).isoformat()),
    ("updated_at_taipei", (NOW+timedelta(seconds=1)).isoformat()),
    ("failed_probe_datasets", [SHADOW]), ("blocking_unapplied_event_datasets", [SHADOW]),
])
def test_bad_counts_same_count_duplicate_and_bad_heartbeat_are_not_admitted(field, value):
    assert errors({**receipt(), field: value})


def test_missing_or_substituted_source_and_generations_never_pass_a_green_summary():
    row = receipt()
    row["datasets"]["outside_allowed_roster"] = row["datasets"].pop(REPLACEMENT)
    assert "observed_dataset_names" in errors(row)
    for key in ("dataset", "observed_version", "applied_version"):
        row = receipt()
        row["datasets"][SHADOW][key] = "different_source" if key == "dataset" else True
        assert errors(row)
    row = receipt()
    del row["blocking_unapplied_event_count"]
    del row["unapplied_event_count"]
    assert "blocking_unapplied_event_count" in errors(row)


def test_stale_receipt_does_not_refresh_and_limits_stay_consumer_specific():
    row = receipt()
    assert event_monitor_age_seconds(row, observed=NOW-timedelta(seconds=2)) == -2
    assert errors(row, NOW+timedelta(seconds=120), max_age_seconds=120) == []
    assert errors(row, NOW+timedelta(seconds=151), max_age_seconds=180) == []
    assert errors(row, NOW+timedelta(seconds=151), max_age_seconds=120) == ["heartbeat_age_seconds"]
    assert errors(row, NOW+timedelta(seconds=181)) == ["heartbeat_age_seconds"]


def test_deferred_version_needs_a_named_current_freeze_and_prior_applied_version():
    row = receipt(pending=True)
    for field, value in (
        ("opening_apply_deferred_datasets", [SHADOW]), ("opening_apply_deferred_count", 0),
        ("opening_apply_deferred", False), ("opening_apply_deferred_until_taipei", NOW.isoformat()),
        ("opening_revision_frozen_at_taipei", (NOW+timedelta(seconds=1)).isoformat()),
        ("opening_apply_deferred_until_taipei", (NOW+timedelta(days=1)).isoformat()),
    ):
        assert "opening_apply_deferred_evidence" in errors({**row, field: value})
    row["datasets"][REPLACEMENT].pop("applied_version")
    assert "applied_dataset_versions" in errors(row)
    row = receipt(shadow_failed=True)
    row["accepted_source_fallbacks"][SHADOW] = SHADOW
    assert "accepted_source_fallbacks" in errors(row)
