import pytest

from stockagent.data_sync import archive_return_progress as view
from stockagent.data_sync.packed_archive_headroom import CONTRACT, D_RESERVE_BYTES


def sample(t, n, b, free, *, phase=None, history=None, measured=None, queue=None, funding=None):
    q = {
        "contract": CONTRACT,
        "cold_residency": "D",
        "apply": True,
        "requested_at_epoch": 50,
        "remaining_archive_objects": n,
        "completed_objects": 100 - n,
        "remaining_archive_bytes": b,
        "completed_bytes": 2000 - b,
        "observed_at_epoch": t,
        "state": "returning" if phase else "waiting",
        "return_stage": phase,
        "stage_samples": measured or [],
        "active_object_bytes": 200,
        "active_object_copied_bytes": 100,
        "return_stage_started_epoch": t - 10,
    }
    f = {
        "contract": "stockagent.archive_return_capacity_recovery.v1",
        "source_objects_deleted": 0,
        "observed_at_epoch": t,
        "verified_objects": 2,
        "reclaimed_D_allocated_bytes": 1000,
        "state": "verified",
        "stage_samples": [],
    }
    ref = {
        "contract": view.CONTRACT + ".reference",
        "epoch": 50,
        "total_objects": 100,
        "total_bytes": 2000,
        "objects": 25,
        "bytes": 1000,
        "D_free": D_RESERVE_BYTES,
        "stamp": 100,
    }
    q.update(queue or {})
    f.update(funding or {})
    return view.observe(q, f, ref, history or {}, now=t, free=D_RESERVE_BYTES + free)


def test_single_disk_wall_rates_count_waits_once_and_preserve_reference():
    v, h = sample(300, 20, 600, 0)
    assert v["reference"]["returned_objects"] == 5 and v["reference"]["returned_bytes"] == 400
    assert v["forecast"]["finish_epoch"] == 600  # 400 bytes returned during 200 wall seconds, 600 left.
    v, h = sample(420, 20, 600, 0, history=h)
    assert v["forecast"]["finish_epoch"] == 900  # A real idle interval lowers the observed rate.
    assert view.public(v, now=420)["reference"]["returned_bytes"] == 400
    assert view.public(v, now=900)["forecast"] is None


def test_buffered_copy_is_not_an_accepted_return():
    v, _ = sample(300, 25, 1000, 0, phase="copying_D")
    assert v["D_gap"] == 900 and v["reference"]["returned_bytes"] == 0 and not v["forecast"]
    out = view.public(v, now=300)
    assert out["phase"] == "copy" and out["stages"]["copy"]["active_finish_at"] == view.utc(310)
    assert out["stages"]["verify"]["active_finish_at"] is None
    assert (
        view.public({**v, "source_path": "private", "blocker": "sensitive path"}, now=300)["blocker"] is None
    )


def test_migration_runway_forecast_is_independent_of_completed_E_return():
    funding = {"D_migration_target_bytes": D_RESERVE_BYTES + 8 * view.GIB}
    result, history = sample(300, 0, 0, 2 * view.GIB, funding=funding)
    assert result["D_gap"] == 0
    assert view.public(result, now=300)["migration_runway"] == {
        "target_bytes": funding["D_migration_target_bytes"], "shortfall_bytes": 6 * view.GIB,
    }
    result, history = sample(660, 0, 0, 3 * view.GIB, history=history,
                             funding={**funding, "reclaimed_D_allocated_bytes": 2 * view.GIB})
    runway = view.public(result, now=660)["migration_runway"]
    assert runway["shortfall_bytes"] == 5 * view.GIB
    assert runway["finish_at"] == view.utc(2460)
    assert runway["net_bytes_per_second"] == view.GIB / 360
    assert view.public(result, now=811)["migration_runway"] is None
    result, _ = sample(1020, 0, 0, 2 * view.GIB, history=history,
                       funding={**funding, "reclaimed_D_allocated_bytes": 4 * view.GIB})
    assert "finish_at" not in view.public(result, now=1020)["migration_runway"]


def test_return_forecast_pauses_on_a_stalled_capacity_dependency_and_resumes_after_grant():
    _, history = sample(300, 20, 600, 0)
    queue = {"error_type": "D_capacity"}
    holding = {"state": "waiting_owner", "blocker": "dataset_versions", "last_verified_epoch": 300}
    value, history = sample(1250, 20, 600, 0, queue=queue, funding=holding, history=history)
    public = view.public(value, now=1250)
    assert public["forecast"] is None and public["forecast_waiting_for_D_release"] is True
    assert public["blocker"] == "dataset_versions" and public["return_blocker"] == "D_capacity"
    assert public["reference"]["returned_objects"] == 5
    assert all("finish_to" not in row for row in public["stages"].values())
    grants = [{"finished_epoch": 1320, "saved": 240, "bytes": 400, "seconds": 35},
              {"finished_epoch": 300, "saved": 100, "bytes": 300, "seconds": 25}]
    restarted, history = sample(1320, 20, 600, 240, queue=queue, history=history,
                                funding={"last_verified_epoch": 1320, "stage_samples": grants})
    public = view.public(restarted, now=1320)
    assert public["forecast_waiting_for_D_release"] is False
    assert public["forecast_sampling_after_D_release"] is True
    assert public["forecast"] is None and public["reference"]["returned_objects"] == 5
    assert history["capacity_resume_epoch"] == 1320
    assert [s["t"] for s in history["samples"]] == [1320]
    new_grant = {"finished_epoch": 1480, "saved": 40, "bytes": 90, "seconds": 15}
    value, history = sample(1500, 17, 460, 285, history=history,
                            funding={"last_verified_epoch": 1480, "stage_samples": [new_grant, *grants]})
    assert view.public(value, now=1500)["forecast"]["sample_seconds"] == 180
    assert value["reference"]["returned_objects"] == 8


def test_per_file_overhead_matters_for_the_small_tail():
    samples = [{"bytes": n * view.GIB, "copy_seconds": 10 + 2 * n, "retire_seconds": 3} for n in (1, 2, 3)]
    assert view._stage_cost(samples, 100, 4 * view.GIB, "copy_seconds") == pytest.approx(1008)
    assert view._stage_cost(samples, 100, 4 * view.GIB, "retire_seconds") == 300
    v, _ = sample(
        300,
        20,
        600,
        0,
        phase="verifying_D",
        measured=[{"bytes": 200, "verify_seconds": 40, "retire_seconds": 3}],
    )
    assert v["stages"]["verify"]["active_finish_epoch"] == 330
    assert v["stages"]["retire"]["active_finish_epoch"] == 333


def test_forecast_waits_for_positive_net_clearance_and_ignores_wrong_campaign():
    old = {
        "scope": [50, 100, 2000],
        "samples": [{"t": 100, "bytes": 700, "objects": 24, "gap": 450}],
    }
    v, _ = sample(300, 20, 600, 0, history=old)
    assert not v["forecast"]
    v, _ = sample(300, 20, 600, 0, history={**old, "scope": [99, 100, 2000]})
    assert v["forecast"]["finish_epoch"] == 600


def test_each_stage_finishes_within_the_same_pipeline_and_partial_rows_are_private():
    q = {
        "contract": CONTRACT,
        "cold_residency": "D",
        "apply": True,
        "requested_at_epoch": 50,
        "remaining_archive_objects": 20,
        "remaining_archive_bytes": 600,
        "completed_objects": 80,
        "completed_bytes": 1400,
        "observed_at_epoch": 300,
        "state": "waiting",
        "smallest_remaining_object_bytes": 5,
        "largest_remaining_object_bytes": 150,
        "stage_samples": [{"bytes": 100, "copy_seconds": 2, "verify_seconds": 1, "retire_seconds": 0.1}],
    }
    f = {
        "contract": "stockagent.archive_return_capacity_recovery.v1",
        "source_objects_deleted": 0,
        "observed_at_epoch": 300,
        "verified_objects": 2,
        "reclaimed_D_allocated_bytes": 1000,
        "state": "verified",
    }
    history = {"scope": [50, 100, 2000], "samples": [{"t": 100, "bytes": 1000, "objects": 25, "gap": 1000}]}
    v, _ = view.observe(q, f, {}, history, now=300, free=D_RESERVE_BYTES)
    s = view.public(v, now=300)["stages"]
    assert s["fund"]["finish_to"] <= s["copy"]["finish_to"]
    assert (
        s["copy"]["finish_from"]
        <= s["copy"]["finish_to"]
        <= s["verify"]["finish_to"]
        <= s["retire"]["finish_to"]
    )
    assert s["retire"]["finish_to"] == view.utc(v["forecast"]["slow_epoch"])
    malformed = {**v, "blocker": {"payload": "private"}, "return_blocker": ["private"]}
    assert view.public(malformed, now=300)["blocker"] is None
def test_measured_wait_and_small_tail_change_the_deadline():
    base = {"t":100, "bytes":1500, "objects":15, "gap":0}
    now = {"t":700, "bytes":500, "objects":10, "gap":0}
    spans = [(100,160), (150,200), (300,400), (500,600)]
    forecast = view._forecast([base], now, 400, intervals=(spans,0))
    assert forecast["measured_work_fraction"] == pytest.approx(.5)
    assert forecast["finish_epoch"] == pytest.approx(1500)


def test_short_prepared_install_reservations_change_workload_but_not_physical_funding_rate():
    samples = [{"t":100, "bytes":3000, "objects":100, "gap":1000, "physical_gap":1000}]
    now = {"t":700, "bytes":2000,"objects":75,"gap":1250,"physical_gap":500}
    v = view._forecast(samples, now, 0)
    assert v["finish_epoch"] == pytest.approx(700+1250*600/500)


def test_new_checkpoint_excludes_pre_checkpoint_speed_and_preserves_its_small_total():
    value, _ = sample(320, 20, 600, 0, history={
        "scope":[50,100,2000], "samples":[{"t":1,"bytes":2000,"objects":100,"gap":1700}]})
    assert value["forecast"]["sample_seconds"] == 220
    value["reference"].update(small_objects=12, compare_finish_epoch=500)
    value["small_objects"] = 8
    public = view.public(value, now=320)
    assert public["reference"]["small_objects"] == 12
    assert public["reference"]["compare_finish_at"] == view.utc(500)
