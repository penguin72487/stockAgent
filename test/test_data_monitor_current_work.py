"""Bounded source-to-dashboard projection. No service, device or market reads."""
from datetime import UTC, datetime, timedelta
import json

import pytest

from scripts import snapshot_data_refresh_services as owner
from stockagent.live.data_monitor_dashboard import project_data_monitor_summary

NOW = datetime(2026, 1, 1, 15, 20, tzinfo=UTC)


def snapshot(root, jobs, *, age=0, **extra):
    path = root / owner._WORK_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = dict(version=1, observed=(NOW - timedelta(seconds=age)).isoformat(), jobs=jobs,
               private_info="NEVER_COPY", **extra)
    path.write_text(json.dumps(raw), encoding="utf-8")
    path.chmod(0o600)
    return path


def row(**kwargs):
    return {**dict(id="routed", state="running", unit="tables", current=7, total=10,
                   eta_seconds=[5, 12], private="NEVER_COPY"), **kwargs}


def test_projection_uses_complete_latest_receipt_and_safe_counts(tmp_path):
    old = (NOW - timedelta(minutes=2)).isoformat()
    snapshot(tmp_path, [row(), row(current=2, observed=old),
                        row(id="cold", state="completed"), row(id="cold", observed=old),
                        row(id="drive", total=None, state="waiting", reason="transfer"),
                        row(id="reclaim", bytes=8192, released_bytes=4096, state="blocked", reason="NEVER_COPY")],
             backup=dict(observed=old, objects=120, bytes=32768, folder="NEVER_COPY"))
    receipt = owner._current_work(tmp_path, now=NOW)
    assert not receipt["stale"]
    assert "NEVER_COPY" not in json.dumps(receipt)
    assert receipt["backup"] == dict(observed=old, objects=120, bytes=32768)
    active, waiting, blocked = receipt["jobs"]
    assert active["current"] == 7 and active["eta_seconds"] == [5, 12]
    assert waiting["id"] == "drive" and waiting["reason"] == "transfer"
    assert "total" not in waiting and "eta_seconds" not in waiting
    assert blocked["bytes"] == 8192 and blocked["released_bytes"] == 4096
    assert "eta_seconds" not in blocked
    assert project_data_monitor_summary({"summary": {"current_work": receipt}})["summary"]["current_work"] == receipt
    snapshot(tmp_path, [row(), row(state="completed")])
    assert owner._current_work(tmp_path, now=NOW)["jobs"] == []


@pytest.mark.parametrize("age,stale", [(300, False), (301, True)])
def test_aging_disables_eta_without_discarding_counts(tmp_path, age, stale):
    snapshot(tmp_path, [row()], age=age)
    actual = owner._current_work(tmp_path, now=NOW)
    assert actual["stale"] is stale
    live = actual["jobs"][0]
    assert live["current"] == 7 and live["stale"] is stale
    assert ("eta_seconds" in live) is not stale


@pytest.mark.parametrize("change", [dict(id="../private"), dict(state="break"), dict(current=True),
                                    dict(current=-1), dict(total=4), dict(released_bytes=2**53),
                                    dict(observed="no"), dict(observed="2050-01-01T00:00:00+00:00"),
                                    dict(observed="2026-01-01T15:10:00"), dict(unit="/hidden")])
def test_invalid_job_does_not_publish_private_information(tmp_path, change):
    snapshot(tmp_path, [row(**change)])
    assert owner._current_work(tmp_path, now=NOW) == {"version": 1, "unavailable": True}


def test_reject_absent_large_malformed_or_redirected_snapshot(tmp_path):
    def unavailable():
        assert owner._current_work(tmp_path, now=NOW) == {"version": 1, "unavailable": True}
    unavailable()
    path = snapshot(tmp_path, [row()])
    path.chmod(0o666)
    unavailable()
    path.chmod(0o600)
    for bad in [b"{" * 2000, b'{"version":1,"version":2}', b"\xFF", b" " * 65537]:
        path.write_bytes(bad)
        unavailable()
    snapshot(tmp_path, [row()])
    target = path.rename(tmp_path / "other")
    path.symlink_to(target)
    unavailable()


def test_storage_preview_reads_only_catalogs_with_no_unbounded_detail(monkeypatch, tmp_path):
    from stockagent.data_sync import storage_monitor as fleet

    root = tmp_path / "artifacts" / "live" / "data_monitor"
    root.mkdir(parents=True)
    raw = {
        "contract": fleet.CONTRACT, "generated_at_utc": NOW.isoformat(),
        "volumes": [{"id": "penguin-d", "capacity": {"state": "NEVER_COPY", "observed_at_utc": NOW.isoformat()},
                     "classification": {"tree": [{"name": "NEVER_COPY"}]}}],
        "operations": {"contract": "stockagent.storage_operations.v1", "observed_at_utc": NOW.isoformat(),
                       "tasks": [{"id": "NEVER_COPY", "private": "NEVER_COPY"}] * 1024,
                       "schedules": [{"id": "storage_pressure", "registered": True, "timer_active": True,
                                      "label": "NEVER_COPY", "secret": "NEVER_COPY"},
                                     {"id": "NEVER_COPY", "label": "NEVER_COPY"}]}}
    (root / "storage_status.json").write_text(json.dumps(raw), encoding="utf-8")
    (root / "d_backup_inventory.json").write_text("{", encoding="utf-8")
    (root / "d_pack_layout.json").symlink_to(root / "storage_status.json")
    observed = []
    original = fleet.read_snapshot
    def read(path):
        observed.append(path.name)
        return original(path)
    monkeypatch.setattr(fleet, "read_snapshot", read)
    actual = owner._storage_preview(tmp_path, now=NOW)
    assert observed == ["storage_status.json", "d_backup_inventory.json"]
    assert len(actual["nodes"]) == 4 and sum(len(n["volumes"]) for n in actual["nodes"]) == 8
    assert [s["id"] for s in actual["operations"]["schedules"]] == ["storage_pressure"]
    assert actual["d_backup_inventory"] is None and actual["d_pack_layout"] is None
    raw_preview = json.dumps(actual)
    assert all(k not in raw_preview for k in ('"tasks"', '"tree"', "NEVER_COPY"))
    assert len(raw_preview) < 16384


def test_absent_storage_status_is_not_a_valid_empty_preview(tmp_path):
    with pytest.raises(ValueError, match="missing storage observation"):
        owner._storage_preview(tmp_path, now=NOW)


def test_current_handoffs_survive_the_public_projection_without_private_data(tmp_path):
    trigger = NOW + timedelta(minutes=12)
    snapshot(tmp_path, [
        row(id="reclaim", unit="files", state="waiting", current=8597, total=9366,
            automation="armed", reason="locks", next=trigger.isoformat()),
        row(id="e_reclaim", unit="bytes", state="blocked", current=42, released_bytes=42,
            total=100, bytes=100, automation="blocked", reason="backup", next=trigger.isoformat()),
        row(id="export_dedup", unit="files", state="verifying", total=None,
            automation="running", released_bytes=9000, reason="scan", path="NEVER_COPY"),
        row(id="inventory", state="waiting", automation="armed", reason="pins"),
    ])
    public = owner._current_work(tmp_path, now=NOW)
    summary = project_data_monitor_summary({"summary": {"current_work": public}})["summary"]
    assert summary["current_work"] == public and "NEVER_COPY" not in json.dumps(summary)
    d, e, exports, other = public["jobs"]
    assert d["automation"] == "armed" and d["next"] == trigger.isoformat()
    assert d["reason"] == "locks" and "eta_seconds" not in d
    assert e["automation"] == "blocked" and "next" not in e and "eta_seconds" not in e
    assert e["reason"] == "backup" and e["released_bytes"] == e["current"]
    assert exports["automation"] == "running" and exports["released_bytes"] == 9000
    assert "total" not in exports and exports["eta_seconds"] == [5, 12]
    assert "automation" not in other and "reason" not in other


@pytest.mark.parametrize("reason", ["pins", "identity", "implementation", "approval", "owner", "reader"])
def test_manual_handoff_does_not_promise_a_worker(tmp_path, reason):
    snapshot(tmp_path, [row(id="export_dedup", unit="files", state="waiting",
                            automation="manual", reason=reason, next="NEVER_COPY")])
    job, = owner._current_work(tmp_path, now=NOW)["jobs"]
    assert job["automation"] == "manual" and job["reason"] == reason
    assert "eta_seconds" not in job and "next" not in job


@pytest.mark.parametrize("next_time", ["NEVER_COPY", "2000-01-01T00:00:00Z", "2026-01-20T04:00:00",
                                      "0001-01-01T00:00:00+08:00", None, 2**60])
def test_trigger_hint_never_exposes_text_or_invalidates_counts(tmp_path, next_time):
    snapshot(tmp_path, [row(id="reclaim", unit="files", state="waiting", automation="armed",
                            reason="owner", next=next_time)])
    job, = owner._current_work(tmp_path, now=NOW)["jobs"]
    assert job["automation"] == "armed" and "next" not in job
    assert job["current"] == 7


@pytest.mark.parametrize("changes", [
    dict(automation="NEVER_COPY"), dict(automation=["NEVER_COPY"]), dict(automation="armed"),
    dict(automation="blocked"), dict(automation="manual"), dict(unit="rows"),
    dict(state="waiting"), dict(state="waiting", reason="NEVER_COPY", automation="armed"),
    dict(state="blocked", reason={"name": "NEVER_COPY"}, automation="blocked"),
    dict(id="e_reclaim", unit="bytes", released_bytes=5, bytes=10),
    dict(id="e_reclaim", unit="bytes", released_bytes=7, bytes=11),
])
def test_bad_handoff_keeps_other_counters_and_cannot_show_an_eta(tmp_path, changes):
    job = row(id="reclaim", unit="files", automation="running")
    snapshot(tmp_path, [{**job, **changes}, row()])
    bad, other = owner._current_work(tmp_path, now=NOW)["jobs"]
    assert bad["automation"] == "unconfirmed"
    assert "NEVER_COPY" not in json.dumps(bad) and "eta_seconds" not in bad
    assert other["current"] == 7 and other["eta_seconds"] == [5, 12]


def test_expired_worker_and_complete_latest_job_hide_automation(tmp_path):
    finished = row(id="export_dedup", unit="files", automation="running")
    other = row(id="reclaim", unit="files", automation="running",
                observed=(NOW - timedelta(seconds=301)).isoformat())
    snapshot(tmp_path, [finished, other, {**finished, "state": "completed"}])
    old, = owner._current_work(tmp_path, now=NOW)["jobs"]
    assert old["id"] == "reclaim" and old["stale"] and old["current"] == 7
    assert "eta_seconds" not in old and "automation" not in old


@pytest.mark.parametrize("done,total,state,age,expected", [
    (0, 233, "running", 0, "running"),
    (20, 233, "running", 301, "stale"),
    (10, 233, "completed", 0, "stale"),
    (233, 233, "completed", 0, "completed"),
    (234, 233, "running", 0, None),
    (True, 233, "running", 0, None),
    (1, 0, "running", 0, None),
    (1, 233, "NEVER_COPY", 0, None),
])
def test_e_backup_has_its_own_denominator_and_never_changes_release(tmp_path, done, total, state, age, expected):
    facts = dict(backup_done=done, backup_total=total, backup_state=state,
                 backup_observed=(NOW - timedelta(seconds=age)).isoformat())
    snapshot(tmp_path, [
        row(id="e_reclaim", unit="bytes", state="waiting", reason="backup",
            current=101, total=200, released_bytes=101, bytes=200, **facts),
        row(id="reclaim", unit="files", **facts),
    ])
    e, d = owner._current_work(tmp_path, now=NOW)["jobs"]
    assert e.get("backup_state") == expected and "automation" not in e
    assert e["reason"] == "backup"
    assert e["released_bytes"] == e["current"] == 101 and e["total"] == 200
    assert "NEVER_COPY" not in json.dumps(e)
    if expected:
        assert e["backup_done"] == done and e["backup_total"] == total
    assert not any(field.startswith("backup_") for field in d)


def allocation(root, **updates):
    path = root / "summary.json"
    payload = dict(contract="stockagent.d.inventory.1024.v1", hardlinks_once=True, scope="packed",
                   observed_at_epoch=NOW.timestamp(), complete=False, allocated_bytes=100,
                   categories=dict(primary=81, protected=16, unclassified=3), internal="NEVER_COPY")
    path.write_text(json.dumps({**payload, **updates}))
    path.chmod(0o400)
    return path


@pytest.mark.parametrize("scope", ["packed", "project"])
@pytest.mark.parametrize("age", [0, 43201])
def test_exclusive_d_allocation_preserves_unknown_and_clock(tmp_path, scope, age):
    path = allocation(tmp_path, scope=scope, observed_at_epoch=NOW.timestamp()-age)
    clean = owner._d_allocation(path, now=NOW, total_bytes=101)
    assert not clean["complete"] and clean["scope"] == scope and clean["stale"] == (age > 43200)
    assert clean["categories"] == dict(primary=81, protected=16, unclassified=3)
    assert clean["allocated_bytes"] == 100 and "NEVER_COPY" not in json.dumps(clean)
    assert owner._d_allocation(path, now=NOW, total_bytes=99) is None


@pytest.mark.parametrize("update", [
    dict(scope="NEVER_COPY"), dict(hardlinks_once=False), dict(hardlinks_once=1), dict(categories=None),
    dict(categories={"NEVER_COPY": 100}), dict(categories={"backup": 101, "staging": -1}),
    dict(categories={"primary": 99, "backup": True}), dict(categories={"history": 1.0}),
    dict(allocated_bytes=0), dict(allocated_bytes=2**53), dict(complete="yes"),
    dict(observed_at_epoch=NOW.timestamp()+11), dict(observed_at_epoch=float("nan")),
    dict(observed_at_epoch="NEVER_COPY"), dict(observed_at_epoch=0), dict(contract="unknown"),
    dict(categories={}), dict(internal="x" * 16384),
])
def test_bad_or_unbalanced_d_receipt_does_not_create_capacity(tmp_path, update):
    assert owner._d_allocation(allocation(tmp_path, **update), now=NOW) is None


def test_d_allocation_rejects_links_duplicates_and_bad_mode(tmp_path):
    path = allocation(tmp_path)
    alias = tmp_path / "alias"
    alias.symlink_to(path)
    assert owner._d_allocation(alias, now=NOW) is None
    alias.unlink()
    alias.hardlink_to(path)
    assert owner._d_allocation(path, now=NOW) is None
    alias.unlink()
    path.chmod(0o644)
    assert owner._d_allocation(path, now=NOW) is None
    path.chmod(0o600)
    path.write_text(path.read_text()[:-1] + ', "complete":true}')
    assert owner._d_allocation(path, now=NOW) is None


@pytest.mark.parametrize("tag,include", [
    ((NOW - timedelta(hours=3)).isoformat(), True),
    ((NOW + timedelta(seconds=1)).isoformat(), False),
    ("NEVER_COPY", False), (None, False),
])
def test_d_stop_time_independent_of_observer(tmp_path, tag, include):
    snapshot(tmp_path, [row(id="reclaim", unit="files", state="blocked", automation="blocked",
                            reason="verification", stopped=tag)])
    item, = owner._current_work(tmp_path, now=NOW)["jobs"]
    assert ("stopped" in item) == include and item["automation"] == "blocked"
    assert "NEVER_COPY" not in json.dumps(item)
    if include:
        assert item["stopped"] == tag and item["stopped"] < item["observed"]
