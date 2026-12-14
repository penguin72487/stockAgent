"""Hard stops in a private writer process with one deterministic spot day."""

from dataclasses import asdict, replace
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

import pytest

from downloader.source_parquet_io import read_parquet
from stockagent.data.working_parquet import reference_path
from stockagent.data_sync import binance_update_journal as journal
from stockagent.data_sync import binance_working_month as managed
from test_binance_source_days import SCOPE, make_day


def _sample():
    day, body = make_day(1)
    read = {day.sha256: body}.__getitem__
    days = (day,)
    frames = journal.SourceReader(read).frames(days, **SCOPE)
    request = journal.Request(
        operation="private-test",
        attempt="first",
        days=days,
        days_sha256=managed.day_batch_sha256(frames, **SCOPE),
        base=None,
        before=None,
        legacy=None,
        **SCOPE,
    )
    return request, frames[0], read


def _guard():
    return None


def _child(root, log, case, expected, prior):
    """Only the disposable interpreter has a profile callback or hard exits."""
    request, _, read = _sample()
    previous = None
    if prior is not None:
        previous = journal.Head(((request.attempt, request.digest()),), prior["tip"])
        request = replace(
            request, attempt="repeat", before=prior["before"], base=prior["base"]
        )
    assert request.digest() == expected
    writer = journal.Recorder(root, log, previous=previous, read_zip=read, guard=_guard)
    native = managed.publish_spot_days.__code__

    def stop(frame, event, result):
        # A call event precedes the first instruction of the real publisher.
        if frame.f_code is not native:
            return
        if event == "call" and case == "begin":
            os._exit(71)
        if event != "return" or result is None:
            return
        assert result["days_sha256"] == request.days_sha256
        assert result["base_sha256"] == request.base
        if case == "visible":
            assert result["changed_days"] == result["written_partitions"] == 1
            assert result["written_payload_bytes"] > 0
            os._exit(72)
        if case == "unchanged":
            assert result["changed_days"] == result["written_payload_bytes"] == 0
            assert result["source_sha256"] == request.base
            assert result["manifest_changed"] is False
            os._exit(73)

    if case != "returned":
        sys.setprofile(stop)
    checkpoint = writer.publish(request, expected=expected)
    if case == "returned":
        assert checkpoint.approvals == ((request.attempt, expected),)
        assert (
            checkpoint.tip == sha256((log / "01.return.json").read_bytes()).hexdigest()
        )
        # No checkpoint has reached the owner outside this interpreter.
        os._exit(74)
    raise AssertionError("requested interruption was not reached")


_CHILD = """
from pathlib import Path
import json, sys
tests, package, module, root, log, case, pin, prior = json.load(sys.stdin)
sys.path[:0] = [tests, package]
import test_binance_journal_interrupt as fixture
assert Path(fixture.journal.__file__).resolve() == Path(module)
fixture._child(Path(root), Path(log), case, pin, prior)
"""


def _snapshot(file):
    meta = file.lstat()
    return meta.st_ino, meta.st_mtime_ns, meta.st_ctime_ns, file.read_bytes()


@pytest.mark.parametrize(
    ("case", "exit_code"),
    [("begin", 71), ("visible", 72), ("unchanged", 73), ("returned", 74)],
)
def test_hard_stop_does_not_supply_an_owner_checkpoint(tmp_path, case, exit_code):
    root, log = tmp_path / "working", tmp_path / "journal"
    root.mkdir(mode=0o700)
    log.mkdir(mode=0o700)
    request, expected_day, read = _sample()
    logical = root / "spot" / request.symbol / (request.month + ".parquet")
    logical.parent.mkdir(parents=True, mode=0o700)
    ref = reference_path(logical)
    previous = prior = original = None
    saved = {}
    if case == "unchanged":
        seed = journal.Recorder(root, log, read_zip=read, guard=_guard)
        previous = seed.publish(request, expected=request.digest())
        original = _snapshot(ref)
        request = replace(
            request,
            attempt="repeat",
            before=sha256(original[-1]).hexdigest(),
            base=json.loads(original[-1])["source_sha256"],
        )
        prior = {"tip": previous.tip, "before": request.before, "base": request.base}
        saved = {p.name: _snapshot(p) for p in log.iterdir()}
        assert set(saved) == {"01.begin.json", "01.return.json"}

    module = Path(journal.__file__).resolve()
    arguments = [
        str(Path(__file__).resolve().parent),
        str(module.parents[2]),
        str(module),
        str(root),
        str(log),
        case,
        request.digest(),
        prior,
    ]
    child = subprocess.run(
        [sys.executable, "-B", "-c", _CHILD],
        input=json.dumps(arguments),
        text=True,
        cwd=tmp_path,
        env={**os.environ, "POLARS_MAX_THREADS": "1", "OMP_NUM_THREADS": "1"},
        capture_output=True,
        timeout=45,
        check=False,
    )
    assert child.returncode == exit_code, child.stderr
    assert not child.stdout
    begin = "02.begin.json" if previous else "01.begin.json"
    names = {*saved, begin}
    if case == "returned":
        names.add("01.return.json")
    records = {p.name: _snapshot(p) for p in log.iterdir()}
    assert set(records) == names
    assert saved.items() <= records.items()
    assert all(stat.S_IMODE((log / name).stat().st_mode) == 0o400 for name in names)
    version, predecessor, payload, origin = json.loads(records[begin][-1])
    assert version == "stockagent.spot_daily_evidence.v1"
    assert predecessor == (previous.tip if previous else None)
    assert payload == json.loads(json.dumps(asdict(request)))
    assert origin is None

    if case == "begin":
        assert not ref.exists() and not list(logical.parent.iterdir())
        visible = None
    else:
        visible = _snapshot(ref)
        actual = read_parquet(logical)
        assert actual.equals(expected_day)
        assert managed.day_batch_sha256((actual,), **SCOPE) == request.days_sha256
        if case == "unchanged":
            assert visible == original
        if case == "returned":
            raw = visible[-1]
            assert json.loads(records["01.return.json"][-1]) == [
                version,
                sha256(records[begin][-1]).hexdigest(),
                request.symbol,
                request.month,
                None,
                sha256(raw).hexdigest(),
                json.loads(raw)["source_sha256"],
                1,
                raw.decode(),
            ]

    # Neither the new reference nor a complete local pair upgrades the last
    # independently held checkpoint. Reject before acquiring any ZIP again.
    with pytest.raises(ValueError, match="unresolved or unexpected journal entry"):
        journal.Recorder(
            root,
            log,
            previous=previous,
            read_zip=lambda _: pytest.fail("unexpected acquisition during resume"),
            guard=_guard,
        )
    assert {p.name: _snapshot(p) for p in log.iterdir()} == records
    assert (_snapshot(ref) if ref.exists() else None) == visible
