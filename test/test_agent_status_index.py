"""Exercise the status snapshot via the public CLI, using only private test receipts."""

from datetime import datetime
import json
from pathlib import Path
import socket
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "agent_workflow.py"
STAMP = "2026-01-02T03:04:05+00:00"
PRIVATE = "private-fixture-text-must-not-appear-in-the-summary"


def cli(state, *args, reject=False):
    result = subprocess.run(
        [sys.executable, "-B", str(SCRIPT), "--state-dir", str(state), *args],
        cwd=state.parent,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if reject:
        assert result.returncode != 0, result.stdout
    else:
        assert result.returncode == 0, result.stderr
    return result.stdout


def brief(state, *args):
    output = cli(state, "status", "--brief", *args)
    assert PRIVATE not in output
    summary = json.loads(output)
    assert summary["snapshot_only"] is True
    assert datetime.fromisoformat(summary["observed_at_utc"]).tzinfo is not None
    assert all("argv" not in run and "log" not in run for run in summary["runs"])
    return summary


def receipt(directory, kind, key, **fields):
    path = directory / f"{kind}s" / key / f"{kind}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {
        "schema_version": 1,
        "host": socket.gethostname(),
        "repo_root": str(ROOT),
        f"{kind}_id": key,
        **fields,
    }
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def add_run(directory, key, task="alpha", **overrides):
    fields = {
        "name": "check",
        "task_id": task,
        "queued_at_utc": STAMP,
        "state": "succeeded",
        "exit_code": 0,
        "argv": ["example", PRIVATE],
        "log": str(directory / "runs" / key / "run.log"),
    }
    return receipt(directory, "run", key, **{**fields, **overrides})


@pytest.fixture
def state(tmp_path):
    directory = tmp_path / "isolated state"
    for key, status in (("alpha", "active"), ("beta", "paused")):
        receipt(
            directory, "task", key,
            state=status, updated_at_utc=STAMP, objective=PRIVATE, next_action=PRIVATE,
        )
    return directory


def test_latest_by_time_then_id_and_filter_before_limit(state):
    # A lexicographically late ID is the oldest. Insert tied timestamps in reverse.
    add_run(state, "z-old", queued_at_utc="2025-01-02T03:04:05+00:00")
    for n in reversed(range(27)):
        add_run(state, f"run-{n:02}", task="alpha" if n < 3 else "beta")
    cli(state, "index", "rebuild")
    summary = brief(state)
    assert summary["tasks"] == {"active": 1, "paused": 1}
    assert [r["run_id"] for r in summary["runs"]] == [f"run-{n:02}" for n in range(17, 27)]
    assert summary["run_receipt_inventory"]["local_scope_count"] == 28
    assert len(brief(state, "--limit", "25")["runs"]) == 25
    selected = brief(state, "--task-id", "alpha", "--limit", "2")
    assert [r["run_id"] for r in selected["runs"]] == ["run-01", "run-02"]
    assert all(r["task_id"] == "alpha" and r["queued_at_utc"] == STAMP for r in selected["runs"])


def test_foreign_host_and_checkout_do_not_claim_local_success(state):
    # The invalid local log path would fail if a remote log were probed here.
    for key, binding in (
        ("a-host", {"host": "other-" + socket.gethostname()}),
        ("b-checkout", {"repo_root": str(state / "other-checkout")}),
    ):
        add_run(state, key, log=str(state / ("x" * 300)), **binding)
    add_run(state, "c-local", state="failed", exit_code=13)
    originals = {p: p.read_bytes() for p in state.glob("*/*/*.json")}
    cli(state, "index", "rebuild")
    summary = brief(state)
    counts = summary["run_receipt_inventory"]
    assert counts["unverified_external_count"] == 2
    assert counts["local_scope_count"] == 1
    assert [(r["run_id"], r["state"], r["exit_code"]) for r in summary["runs"]] == [
        ("a-host", "foreign_unverified", None),
        ("b-checkout", "foreign_unverified", None),
        ("c-local", "failed", 13),
    ]
    assert all(path.read_bytes() == data for path, data in originals.items())


@pytest.mark.parametrize(
    "args",
    [("--limit", "0"), ("--limit", "26"), ("--limit", "bad"), ("--architecture",)],
)
def test_invalid_brief_flags_rejected_even_with_valid_snapshot(state, args):
    add_run(state, "check")
    cli(state, "index", "rebuild")
    cli(state, "status", "--brief", *args, reject=True)


def test_failed_rebuild_preserves_previous_snapshot(state):
    add_run(state, "before")
    cli(state, "index", "rebuild")
    before = brief(state)
    add_run(state, "during")
    damaged = add_run(state, "invalid")
    damaged.write_text("{truncated", encoding="utf-8")
    cli(state, "index", "rebuild", reject=True)
    assert brief(state)["runs"] == before["runs"]
    add_run(state, "invalid")
    cli(state, "index", "rebuild")
    assert [r["run_id"] for r in brief(state)["runs"]] == ["before", "during", "invalid"]


def test_missing_and_damaged_snapshot_require_explicit_rebuild(state):
    add_run(state, "check")
    cli(state, "status", "--brief", reject=True)
    sources = set(state.rglob("*"))
    cli(state, "index", "rebuild")
    assert brief(state, "--limit", "1")["runs"][0]["run_id"] == "check"
    # Corrupt only generated snapshot files, without depending on an index filename.
    for path in set(state.rglob("*")) - sources:
        if not path.is_symlink() and path.is_file() and path.stat().st_size:
            path.write_bytes(b"corrupt snapshot")
    cli(state, "status", "--brief", reject=True)
    cli(state, "index", "rebuild")
    assert brief(state)["runs"][0]["run_id"] == "check"


def test_refresh_rechecks_lifecycle_and_only_parses_changed_receipts(state):
    from scripts.agent_status_index import INDEX_NAME, brief as read_snapshot, build_index
    from scripts.agent_workflow import Workflow

    wf = Workflow(ROOT, state)
    add_run(state, "old")
    add_run(state, "dynamic", state="running", process={"pid": 999999999})
    queued = add_run(state, "waiting", state="queued", queued_at_utc="2001-01-01T00:00:00+00:00")
    build_index(wf, refresh=False)
    snapshot = state / INDEX_NAME
    assert snapshot.stat().st_mode & 0o777 == 0o600
    assert PRIVATE.encode() not in snapshot.read_bytes()
    assert [row["state"] for row in read_snapshot(wf)["runs"]] == [
        "launch_unverified", "interrupted", "succeeded"
    ]
    assert build_index(wf, refresh=True)["read_receipts"] == 2
    queued.unlink()
    add_run(state, "old", state="failed", exit_code=1)
    add_run(state, "new")
    data = build_index(wf, refresh=True)
    assert (data["read_receipts"], data["reused_receipts"], data["removed_from_index"]) == (3, 2, 1)
    expected = [(r["run_id"], r["state"]) for r in wf.runs()]
    assert [(r["run_id"], r["state"]) for r in read_snapshot(wf)["runs"]] == expected
    with pytest.raises(ValueError, match="incompatible"):
        read_snapshot(Workflow(ROOT.parent, state))


def test_mutation_or_publish_failure_preserves_snapshot(state, monkeypatch):
    from scripts import agent_status_index as index
    from scripts.agent_workflow import Workflow

    wf = Workflow(ROOT, state)
    add_run(state, "existing")
    index.build_index(wf, refresh=False)
    old = (state / index.INDEX_NAME).read_bytes()
    original = index._project

    def change(*args):
        row = original(*args)
        add_run(state, "racing")
        return row

    with monkeypatch.context() as m:
        m.setattr(index, "_project", change)
        add_run(state, "new")
        with pytest.raises(ValueError, match="inventory changed"):
            index.build_index(wf, refresh=True)
    assert (state / index.INDEX_NAME).read_bytes() == old

    def fail_publish(candidate, target):
        assert [r["run_id"] for r in index.brief(wf)["runs"]] == ["existing"]
        raise OSError("simulated publication failure")

    monkeypatch.setattr(index, "durable_replace", fail_publish)
    with pytest.raises(OSError, match="publication failure"):
        index.build_index(wf, refresh=True)
    assert (state / index.INDEX_NAME).read_bytes() == old
    assert not list(state.glob(".building-status-*"))


def test_concurrent_refresh_and_reader(state):
    from concurrent.futures import ThreadPoolExecutor
    from scripts import agent_status_index as index
    from scripts.agent_workflow import Workflow

    wf = Workflow(ROOT, state)
    add_run(state, "one")
    index.build_index(wf, refresh=False)
    add_run(state, "two")
    with ThreadPoolExecutor(max_workers=3) as pool:
        jobs = [pool.submit(index.build_index, wf, refresh=True) for _ in range(3)]
        for _ in range(10):
            assert len(index.brief(wf)["runs"]) in {1, 2}
        assert sum(job.result()["read_receipts"] for job in jobs) == 1
    assert len(index.brief(wf)["runs"]) == 2


def test_rejects_linked_inventory(state):
    (state / "runs").symlink_to(state / "tasks", target_is_directory=True)
    cli(state, "index", "rebuild", reject=True)


def test_shell_defers_activation_only_for_brief_and_keeps_explicit_venv(tmp_path):
    """Exercise both real shell scripts without touching an actual workflow directory."""
    checkout = tmp_path / "isolated checkout"
    scripts = checkout / "scripts"
    scripts.mkdir(parents=True)
    wrapper = scripts / "stockagent-agent.sh"
    wrapper.write_bytes((ROOT / "scripts" / wrapper.name).read_bytes())

    # Instrument only the fixture copy. Preserve the activation body and all callers.
    runtime = (ROOT / "scripts/runtime_env.sh").read_text(encoding="utf-8")
    marker = "activate_fintech_runtime() {"
    assert runtime.count(marker) == 1
    probe = r'''printf '%s\n' "${FUNCNAME[1]}" >> "$ACTIVATION_LOG"'''
    (scripts / "runtime_env.sh").write_text(
        runtime.replace(marker, f"{marker}\n  {probe}"), encoding="utf-8"
    )
    (scripts / "agent_workflow.py").write_text(
        """import json, os, sys
print(json.dumps([sys.argv[1:], sys.executable, sys.prefix, os.environ["FINTECH_ENV_PATH"],
                  sys.flags.no_site, os.environ["PYTHONPATH"].split(os.pathsep)]))
""",
        encoding="utf-8",
    )

    role = tmp_path / "selected role"
    subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(role)], check=True)
    selected = role / "bin/python"
    other = tmp_path / "other checkout"
    other.mkdir()
    log = tmp_path / "activations"
    env = {
        "HOME": str(tmp_path),
        "PATH": "/usr/bin:/bin",
        "STOCKAGENT_REPO_ROOT": str(checkout),
        "FINTECH_ENV_PATH": sys.prefix,
        "PYTHON_BIN": str(selected),
        "PYTHONPATH": str(other),
        "ACTIVATION_LOG": str(log),
    }
    normal = ["source", "run_fintech_python"]
    for args, expected in [
        (["status", "--brief", "--task-id", "alpha", "--limit", "3"], ["run_fintech_python"]),
        (["status"], normal),
        (["index", "refresh"], normal),
        (["run", "alpha", "--", "echo", "status", "--brief", "one argument"], normal),
    ]:
        log.write_text("", encoding="utf-8")
        result = subprocess.run(
            ["bash", str(wrapper), *args], cwd=tmp_path, env=env,
            capture_output=True, text=True, check=True, timeout=30,
        )
        assert log.read_text(encoding="utf-8").splitlines() == expected
        assert json.loads(result.stdout) == [
            args, str(selected), str(role), str(role), 0, [str(checkout), str(other)]
        ]
