"""The successor may allocate development attention but cannot spend or promote."""

import pytest
from scripts import plan_rsi_asof_successor as successor
from stockagent.research.rsi.engine import sha

BUDGET = dict(
    child_input_mib=1,
    child_output_mib=1,
    child_memory_mib=1,
    child_wall_s=2,
    child_cpu_s=2,
)


def row(i, **extra):
    return (
        dict(
            tag=f"dev{i}-scan",
            wall=0.25,
            kernel=0.02,
            cpu=0.2,
            input_bytes=30,
            output_bytes=10,
            rss=20,
        )
        | extra
    )


def test_only_suggest_batching_when_a_useful_group_fits():
    workload = [row(i) for i in range(5)]
    result = successor.schedule(workload, BUDGET)
    assert result["upper_bounds_if_stage_free"]["kernel_only"] == pytest.approx(
        1 / 0.92
    )
    assert result["observed_speedup"] is None
    assert result["proposed_groups"] == [[r["tag"] for r in workload]]
    assert result["hypothesis"] == "batch_same_program_within_development"
    assert (
        successor.schedule([row(0, rss=999), row(1, rss=999)], BUDGET)["hypothesis"]
        == "profile_non_kernel_stages"
    )
    assert (
        successor.schedule([row(0, kernel=0.25)], BUDGET)["upper_bounds_if_stage_free"][
            "kernel_only"
        ]
        is None
    )


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("input_bytes", 510000),
        ("output_bytes", 510000),
        ("wall", 0.95),
        ("cpu", 0.92),
        ("rss", 505),
    ],
)
def test_packet_caps_preserve_logical_work(key, value):
    workload = [row(i, **{key: value}) for i in range(3)]
    assert successor.schedule(workload, BUDGET)["proposed_groups"] == [
        ["dev0-scan", "dev1-scan"],
        ["dev2-scan"],
    ]


@pytest.mark.parametrize(
    "bad",
    [
        dict(tag="unseen1-scan"),
        dict(tag="qual1-scan"),
        dict(tag="dev0-scan"),
        dict(tag="dev1-events"),
        dict(input_bytes=-1),
        dict(output_bytes=1 << 20),
        dict(wall=0.01),
        dict(rss=1025),
        dict(cpu=float("nan")),
    ],
)
def test_bad_telemetry_cannot_drive_meta_search(bad):
    with pytest.raises(ValueError):
        successor.schedule([row(0), row(1, **bad)], BUDGET)


def test_rolled_back_entry_cannot_plan(monkeypatch, tmp_path):
    node = {"decision": {"prompt": "prior"}}
    monkeypatch.setattr(successor, "archive", lambda *args, **kwargs: node)
    monkeypatch.setattr(
        successor, "transition", lambda *a: dict(active=sha({"decision": "other"}))
    )
    monkeypatch.setattr(
        successor, "development_view", lambda *args: pytest.fail("read after rollback")
    )
    with pytest.raises(ValueError, match="rolled back"):
        successor.plan(tmp_path, "", "")


def test_no_revaluation_or_new_budget(monkeypatch, tmp_path):
    node = {"decision": {"prompt": "prior"}, "error_memory": {"prompt-drop": 39}}
    monkeypatch.setattr(successor, "archive", lambda *args, **kwargs: node)
    monkeypatch.setattr(successor, "transition", lambda *a: dict(active=sha(node)))
    monkeypatch.setattr(
        successor,
        "development_view",
        lambda *args: ([row(0)], [["fixed", "adaptive"]], BUDGET),
    )
    output = successor.plan(tmp_path, "", "")
    assert output["id"] == sha(output["plan"])
    assert (
        output["plan"]["authorized_calls"] == 0
        and not output["plan"]["financial_admission"]
    )
    assert output["plan"]["aliases"] == [["fixed", "adaptive"]]
    assert output["plan"]["excluded_prompt_errors"] == {"prompt-drop": 39}
    assert not list(tmp_path.iterdir())
