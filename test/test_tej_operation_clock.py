"""Different Windows/WSL wall clocks must not strand exact source evidence."""
from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
import os
from uuid import uuid4

import pytest

from downloader.artifact_io import atomic_write_json
from downloader.tej_history import connect
from downloader.tej_metadata_recovery import (
    CONTRACT, FILE_CLOCK_CONTRACT, RETRY_SCHEDULED, failed_plan_proof, metadata_recovery_policy,
    recover_failed_metadata,
)
from test_tej_history import registry
from test_tej_metadata_recovery import CONFIG, FreshBridge, failed_metadata
from test_tej_metadata_contention import uncommitted_failure
from test_tej_discovery_response_recovery import discovery


def set_source_failure_clock(root, outcome, offset):
    """Keep host filesystem/commit order intact; skew only the remote clock."""
    boundary = datetime.now(UTC)
    value = json.loads(outcome.read_text())
    value["observed_at_utc"] = (boundary + timedelta(seconds=offset)).isoformat()
    atomic_write_json(outcome, value)
    with closing(connect(root)) as con, con:
        con.execute("UPDATE traffic SET completed_at_utc=?", (datetime.now(UTC).isoformat(),))


def test_proven_metadata_failure_survives_positive_source_clock_skew(failed_metadata):
    _, root, task, prepared, outcome, *_ = failed_metadata
    set_source_failure_clock(root, outcome, 1.057264)
    before = prepared.read_bytes(), outcome.read_bytes()
    assert failed_plan_proof(root, task)["prepared"] == prepared
    bridge = FreshBridge()
    result = recover_failed_metadata(root, bridge, policy=metadata_recovery_policy(CONFIG))
    assert result["state"] == RETRY_SCHEDULED
    assert bridge.calls == ["inspect_notices", "confirm_metadata_error_cleared"]
    assert (prepared.read_bytes(), outcome.read_bytes()) == before


def test_changed_clock_validator_rechecks_only_local_evidence_cooldown(failed_metadata):
    _, root, task, _, outcome, *_ = failed_metadata
    set_source_failure_clock(root, outcome, 1.057264)
    old = {"contract": CONTRACT, "state": "metadata_evidence_requires_review",
           "attempted_at_utc": task["attempted_at_utc"], "failures": 63,
           "next_check_at_utc": (datetime.now(UTC) + timedelta(seconds=900)).isoformat()}
    with closing(connect(root)) as con, con:
        con.execute("INSERT INTO meta VALUES (?,?)", ("metadata_recovery." + task["task_id"], json.dumps(old)))
    result = recover_failed_metadata(root, FreshBridge(), policy=metadata_recovery_policy(CONFIG))
    assert result["state"] == RETRY_SCHEDULED
    assert result["backoff_seconds"] == 60  # Local validator failures are not source failures.


@pytest.mark.parametrize("fault", [None, "late_native_evidence", "competing_plan"])
def test_delayed_queue_failure_uses_only_unique_bounded_native_evidence(failed_metadata, fault):
    _, root, task, prepared, outcome, *_ = failed_metadata
    started = datetime.now(UTC) - timedelta(hours=3)
    native = started + timedelta(minutes=21 if fault == "late_native_evidence" else 3)
    finished = started + timedelta(hours=2)
    original = json.loads(outcome.read_bytes())
    atomic_write_json(outcome, {**original, "observed_at_utc": native.isoformat()})
    for path, stamp in ((prepared, started + timedelta(seconds=1)), (outcome, native)):
        os.utime(path, (stamp.timestamp(), stamp.timestamp()))
    with closing(connect(root)) as con, con:
        con.execute("UPDATE tasks SET attempted_at_utc=? WHERE task_id=?", (started.isoformat(), task["task_id"]))
        con.execute("UPDATE traffic SET started_at_utc=?,completed_at_utc=?", (started.isoformat(), finished.isoformat()))
    task["attempted_at_utc"] = started.isoformat()
    if fault == "competing_plan":
        rival = prepared.with_name(f"{task['task_id']}-{uuid4().hex}.json")
        rival.write_bytes(prepared.read_bytes())
        stamp = (started + timedelta(hours=1)).timestamp()
        os.utime(rival, (stamp, stamp))
    if fault is None:
        assert failed_plan_proof(root, task)["prepared"] == prepared
        bridge = FreshBridge()
        result = recover_failed_metadata(root, bridge, policy=metadata_recovery_policy(CONFIG))
        assert result["state"] == RETRY_SCHEDULED
        assert bridge.calls == ["inspect_notices", "confirm_metadata_error_cleared"]
    else:
        with pytest.raises(ValueError):
            failed_plan_proof(root, task)


@pytest.mark.parametrize("offset,accepted", [(-0.208, True), (-5.0, True), (-5.1, False)])
def test_prepared_file_clock_step_requires_bounded_unambiguous_source_proof(failed_metadata, offset, accepted):
    _, root, task, prepared, outcome, *_ = failed_metadata
    started = datetime.fromisoformat(task["attempted_at_utc"])
    original = prepared.read_bytes(), outcome.read_bytes()
    stamp = (started + timedelta(seconds=offset)).timestamp()
    os.utime(prepared, (stamp, stamp))
    if not accepted:
        with pytest.raises(ValueError):
            failed_plan_proof(root, task)
        assert recover_failed_metadata(root, FreshBridge(), policy=metadata_recovery_policy(CONFIG)) is None
        return
    proof = failed_plan_proof(root, task)
    assert proof['prepared'] == prepared and proof['file_clock_contract'] == FILE_CLOCK_CONTRACT
    assert proof['prepared_file_clock_evidence']['outside_local_window_seconds'] < 0
    result = recover_failed_metadata(root, FreshBridge(), policy=metadata_recovery_policy(CONFIG))
    assert result['state'] == RETRY_SCHEDULED
    assert (prepared.read_bytes(), outcome.read_bytes()) == original


def test_early_prepared_file_rejects_overlapping_metadata_traffic(failed_metadata):
    _, root, task, prepared, *_ = failed_metadata
    started = datetime.fromisoformat(task['attempted_at_utc'])
    stamp = (started - timedelta(seconds=0.2)).timestamp()
    os.utime(prepared, (stamp, stamp))
    with closing(connect(root)) as con, con:
        con.execute("INSERT INTO traffic VALUES ('competing','discover',?,?,'failed')",
                    ((started - timedelta(seconds=0.4)).isoformat(),
                     (started + timedelta(seconds=1)).isoformat()))
    with pytest.raises(ValueError, match='overlapping metadata traffic'):
        failed_plan_proof(root, task)
    bridge = FreshBridge()
    assert recover_failed_metadata(root, bridge, policy=metadata_recovery_policy(CONFIG)) is None
    assert bridge.calls == []


def test_file_clock_validator_upgrade_rechecks_previous_local_failure(failed_metadata):
    _, root, task, prepared, *_ = failed_metadata
    started = datetime.fromisoformat(task['attempted_at_utc'])
    stamp = (started - timedelta(seconds=0.2)).timestamp()
    os.utime(prepared, (stamp, stamp))
    old = {'contract': CONTRACT, 'state': 'metadata_evidence_requires_review',
           'attempted_at_utc': task['attempted_at_utc'], 'failures': 473,
           'next_check_at_utc': (datetime.now(UTC) + timedelta(minutes=15)).isoformat(),
           'evidence_clock_contract': 'bounded_cross_clock_operation_window_v1'}
    with closing(connect(root)) as con, con:
        con.execute('INSERT INTO meta VALUES (?,?)', ('metadata_recovery.' + task['task_id'], json.dumps(old)))
    result = recover_failed_metadata(root, FreshBridge(), policy=metadata_recovery_policy(CONFIG))
    assert result['state'] == RETRY_SCHEDULED and result['backoff_seconds'] == 60


class SkewedReadback(FreshBridge):
    def __init__(self, skew):
        super().__init__()
        self.skew = skew

    def execute(self, root, task):
        payload, output, seconds = super().execute(root, task)
        stamp = datetime.fromisoformat(payload["observed_at_utc"])
        payload["observed_at_utc"] = (stamp + timedelta(seconds=self.skew)).isoformat()
        atomic_write_json(output, payload)
        return payload, output, seconds


@pytest.mark.parametrize("skew", [-1.1, 1.1])
def test_fresh_owned_interface_accepts_bounded_bidirectional_clock_skew(failed_metadata, skew):
    _, root, _, *_ = failed_metadata
    bridge = SkewedReadback(skew)
    result = recover_failed_metadata(root, bridge, policy=metadata_recovery_policy(CONFIG))
    assert result["state"] == RETRY_SCHEDULED
    assert "plan" not in bridge.calls and "download" not in bridge.calls


@pytest.mark.parametrize("offset", [-20, 5.1, 60])
def test_excessive_source_clock_skew_never_licenses_recovery(failed_metadata, offset):
    _, root, task, _, outcome, *_ = failed_metadata
    set_source_failure_clock(root, outcome, offset)
    bridge = FreshBridge()
    assert recover_failed_metadata(root, bridge, policy=metadata_recovery_policy(CONFIG)) is None
    assert bridge.calls == []
    with closing(connect(root)) as con:
        assert con.execute("SELECT state FROM tasks WHERE task_id=?", (task["task_id"],)).fetchone()[0] == "blocked"


def test_rolled_back_negative_classification_uses_same_clock_contract(uncommitted_failure):
    from downloader.tej_scheduler import recover_complete_local_response
    root, task, prepared, outcome, diagnostic = uncommitted_failure
    boundary = datetime.fromisoformat(json.loads(diagnostic.read_text())["observed_at_utc"])
    value = json.loads(outcome.read_text())
    value["observed_at_utc"] = (boundary + timedelta(seconds=1.1)).isoformat()
    atomic_write_json(outcome, value)
    # Local file writes must precede the local diagnostic/worker boundaries.
    doc = json.loads(diagnostic.read_text()); doc["observed_at_utc"] = datetime.now(UTC).isoformat()
    atomic_write_json(diagnostic, doc)
    atomic_write_json(root / "worker_status.json", {"state": "waiting_metadata", "observed_at_utc": datetime.now(UTC).isoformat()})
    original = [p.read_bytes() for p in (prepared, outcome, diagnostic)]
    assert recover_complete_local_response(root)
    assert [p.read_bytes() for p in (prepared, outcome, diagnostic)] == original
    with closing(connect(root)) as con:
        assert con.execute("SELECT state FROM tasks WHERE task_id=?", (task["task_id"],)).fetchone()[0] == "blocked"


def test_complete_discovery_readback_accepts_remote_clock_not_future_local_action(discovery):
    from downloader.tej_scheduler import finished_discovery_response
    root, task, _, output, _ = discovery
    payload = json.loads(output.read_text())
    payload["observed_at_utc"] = (datetime.now(UTC) + timedelta(seconds=1.1)).isoformat()
    atomic_write_json(output, payload)
    atomic_write_json(root / "worker_status.json", {"state": "waiting_metadata", "observed_at_utc": datetime.now(UTC).isoformat()})
    assert finished_discovery_response(root, task["task_id"]) == output


