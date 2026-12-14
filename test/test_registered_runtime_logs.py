from __future__ import annotations

import fcntl
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path

import pytest

from downloader import registered_runtime_log as logs
from stockagent.live import data_monitor_dashboard as dashboard


def path_pair(root, scope="intraday"):
    directory, lock = logs.paths(root, scope)
    directory.mkdir(parents=True)
    return directory, lock


def write_progress(path, progress):
    path.write_text(f"download:bybit: 20%|#| {progress}/10 [00:10<00:40, 1.0it/s]\n")


def publish(root, lock, name, scope="intraday"):
    with lock.open("a+b") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        logs.publish_from_writer(root, scope, name, stream.fileno())


def test_daily_retry_binds_the_last_cycle_and_terminal_step_without_scanning(tmp_path):
    now = datetime.now(timezone.utc)
    directory, lock = path_pair(tmp_path, "daily")
    run = "registered-daily-20261211T223002999295973Z"
    log = directory / (run + ".log")
    publish(tmp_path, lock, log, "daily")
    record = directory.parent / "registered_daily_runs.tsv"
    line = f"{now.isoformat()}\t{run}\tonce\t1\tdeferred\t960\tcoinmetrics_community\t{log}\n"
    record.write_text(line)
    os.link(record, tmp_path/"backup-log-link")
    step = "coinmetrics_community_update"
    receipt = dict(schema_version=1, run_id=run, run_mode="once", step=step, state="deferred",
                   exit_code=75, ended_at_utc=(now-timedelta(seconds=400)).isoformat())
    for name in (run, "latest"):
        path = directory / "step_receipts" / name / (step + ".json")
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(receipt))
    assert logs.retry_delay(tmp_path, run, now=now-timedelta(seconds=350)) == 250
    assert logs.retry_delay(tmp_path, run, now=now-timedelta(seconds=401)) is None
    assert logs.retry_delay(tmp_path, run, now=now) == 0
    with lock.open("a+b") as fd:
        def observe(at=now):
            return logs.deferred_daily_groups(tmp_path, run, fd.fileno(), now=at)
        assert observe() == ("coinmetrics_community",)
        record.write_text(line.replace("coinmetrics_community", step))
        assert observe() == ("coinmetrics_community",)
        record.write_text(line.replace("coinmetrics_community", f"coinmetrics_community,{step}"))
        assert not observe()
        record.write_text(line)
        assert not observe(now - timedelta(seconds=350))
        assert not observe(now + timedelta(days=1))
        record.write_text(line.replace("coinmetrics_community", "coinmetrics_community,yahoo"))
        assert not observe()
        record.write_text(line)
        path.write_text(json.dumps(dict(receipt, state="complete", exit_code=0)))
        assert not observe()
        path.write_text(json.dumps(receipt))
        logs.publish_from_writer(tmp_path, "daily", directory/"registered-daily-newer.log", fd.fileno())
        assert not observe()


def test_bootstrap_and_resume_choose_proven_current_run_without_a_directory_scan(tmp_path, monkeypatch):
    directory, lock = path_pair(tmp_path)
    old = directory / "registered-intraday-20261127T000001Z.log"
    new = directory / "registered-intraday-20261128T000001Z.log"
    write_progress(old, 4)
    write_progress(new, 2)
    os.utime(old, ns=(3_000_000_000, 3_000_000_000))
    os.utime(new, ns=(2_000_000_000, 2_000_000_000))
    assert logs.bootstrap(tmp_path, "intraday") == "bootstrapped"

    def forbidden(*args, **kwargs):
        raise AssertionError("hot minute path scanned historical logs")

    monkeypatch.setattr(logs, "legacy_latest", forbidden)
    assert dashboard._runtime_progress(tmp_path)[0]["current"] == 4
    next_log = directory / "registered-intraday-20261128T001002Z.log"
    publish(tmp_path, lock, next_log)
    write_progress(next_log, 7)
    # Touching an unrelated older log no longer changes the owner's head.
    write_progress(new, 1)
    assert dashboard._runtime_progress(tmp_path)[0]["current"] == 7
    assert logs.bootstrap(tmp_path, "intraday") == "head_already_ready"


def test_bootstrap_does_not_compete_with_running_writer(tmp_path):
    _, lock = path_pair(tmp_path)
    with lock.open("a+b") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert logs.bootstrap(tmp_path, "intraday") == "writer_busy"


@pytest.mark.parametrize("fault", ["absent", "inode_replaced", "link", "wrong_scope", "head_replaced", "oversized", "fifo"])
def test_missing_or_invalid_head_does_not_reuse_previous_log_or_fallback(tmp_path, monkeypatch, fault):
    directory, lock = path_pair(tmp_path)
    log = directory / "registered-intraday-20261128T000001Z.log"
    write_progress(log, 5)
    publish(tmp_path, lock, log)
    head = directory / logs.HEAD
    if fault == "absent":
        head.unlink()
    elif fault == "inode_replaced":
        log.rename(directory / "retained-old-inode.log")
        write_progress(log, 5)
    elif fault == "link":
        log.rename(directory / "retained-old-inode.log")
        log.symlink_to(directory / "retained-old-inode.log")
    elif fault == "wrong_scope":
        head.write_text(json.dumps({**json.loads(head.read_text()), "name": "registered-daily-123.log"}))
    elif fault == "head_replaced":
        head.rename(directory / "old-head.json")
        head.symlink_to(directory / "old-head.json")
    elif fault == "oversized":
        head.write_bytes(b"x" * 513)
    elif fault == "fifo":
        log.unlink()
        os.mkfifo(log)

    def forbidden(*args, **kwargs):
        raise AssertionError("invalid head triggered history scan")

    monkeypatch.setattr(logs, "legacy_latest", forbidden)
    assert dashboard._runtime_progress(tmp_path) == []


def test_writer_cannot_persist_head_for_out_of_scope_log(tmp_path):
    directory, lock = path_pair(tmp_path)
    log = directory / "registered-intraday-20261128T000001Z.log"
    publish(tmp_path, lock, log)
    bad = tmp_path / "registered-intraday-other.log"
    with pytest.raises(ValueError, match="outside"):
        publish(tmp_path, lock, bad)
    assert not (directory / logs.HEAD).exists()
    assert not bad.exists()


def test_read_limits_progress_to_the_original_tail_size(tmp_path):
    directory, lock = path_pair(tmp_path)
    log = directory / "registered-intraday-20261128T000001Z.log"
    payload = b"x" * (logs.TAIL_BYTES + 32) + b"last progress"
    log.write_bytes(payload)
    publish(tmp_path, lock, log)
    assert logs.read_tail(tmp_path, "intraday") == payload[-logs.TAIL_BYTES:].decode()
