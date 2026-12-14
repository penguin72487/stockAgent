"""Pure synthetic observations. All stat fields are supplied by this fixture."""

import json
import stat
from types import SimpleNamespace

import pytest

from stockagent.data_sync import metadata_retry_pressure as pressure

ATTEMPT = "a" * 32
BINDING = "b" * 64
NOW = 1_800_000_000


def info(ino, blocks=8, **changes):
    fields = dict(
        st_dev=7,
        st_ino=ino,
        st_uid=1000,
        st_gid=1000,
        st_nlink=1,
        st_mode=stat.S_IFREG | 0o600,
        st_blocks=blocks,
        st_size=1 << 26,
        st_mtime_ns=20,
        st_ctime_ns=30,
    )
    return SimpleNamespace(**(fields | changes))


def row(ino, blocks=8, *, attempt=ATTEMPT, storage="scratch", **changes):
    st = info(ino, blocks, **changes)
    token = pressure.watch(attempt, st, storage=storage)
    return pressure.observe(token, st, st)


def failure(**changes):
    attempt = changes.get("attempt", ATTEMPT)
    first, second = row(1, attempt=attempt), row(2, 16, attempt=attempt)
    values = dict(
        attempt=attempt,
        volume_dev=7,
        binding=BINDING,
        now=NOW,
        indexes=[first, second],
        failed=first.token,
        hard_growth=8192,
    )
    return pressure.on_failure(**(values | changes))


def gone(ino, attempt=ATTEMPT):
    return pressure.released(row(ino, attempt=attempt).token, info(ino, st_nlink=0))


def advice(attempt=ATTEMPT, now=NOW, previous=None):
    sample = failure(attempt=attempt, now=now)
    return pressure.after_cleanup(
        sample,
        removed=[gone(1, attempt), gone(2, attempt)],
        now=now + 10,
        previous=previous,
    )


def wait(note, **changes):
    args = dict(
        failed_attempt=ATTEMPT,
        binding=BINDING,
        volume_dev=7,
        now=NOW + 10,
        hard_ready=True,
        floor=1000,
        reserved=2000,
        hard_growth=8192,
        available=11192,
    )
    return pressure.next_attempt(note, **(args | changes))


def test_only_disposable_live_allocations_count_once():
    first, second = row(1), row(2, 16)
    sample = failure(
        indexes=[
            first,
            second,
            first,
            row(2, 16),
            row(3, storage="checkpoint"),
            row(4, storage="reserved"),
            row(5, storage="retained"),
        ]
    )
    assert sample.extra_bytes == 8192
    assert pressure.watch(ATTEMPT, None, storage="ram") is None
    assert failure(indexes=[first, first]) is None
    assert failure(indexes=[first, row(2, 0)]) is None
    assert failure(indexes=[first, second, row(2, 24)]) is None
    assert failure(indexes=[first, second, row(2, 16, storage="reserved")]) is None
    assert failure(indexes=[first, second, None]) is None
    assert failure(indexes=[first, second] * 33) is None


def test_owner_growth_and_pre_copy_checkpoint_charge():
    assert failure(hard_growth=4096) is None
    assert failure(indexes=[row(2)]) is None
    assert failure(failed=None) is None
    assert failure(failed=None, hard_growth=4096).extra_bytes == 12288
    n = 65537
    growth = (6 * n + 4) // 5 + 1024**2 + 128 * 1024
    pre = dict(failed=None, checkpoint_bytes=n, hard_growth=growth)
    sample = failure(**pre)
    assert sample.extra_bytes == 12288
    assert sample.hard_growth == growth
    assert failure(**(pre | {"failed": row(1).token})) is None
    assert failure(**(pre | {"hard_growth": growth + 128 * 1024})) is None
    assert failure(failed=None, hard_growth=growth) is None


@pytest.mark.parametrize(
    "other",
    [
        row(2, attempt="c" * 32),
        row(2, st_dev=8),
        row(2, st_nlink=2),
        row(2, st_mode=stat.S_IFLNK),
        row(2, st_mode=stat.S_IFIFO),
        row(2, -1),
        row(2, True),
        row(2, 1 << 55),
        row(False),
    ],
)
def test_wrong_scope_or_invalid_allocation_disables_sample(other):
    assert failure(indexes=[row(1), row(3), other]) is None


def test_replacement_change_and_close_boundaries():
    token = pressure.watch(ATTEMPT, info(1))
    assert pressure.identity(info(1)) == (7, 1)
    assert pressure.observe(token, info(1, 16), info(1, 16)) is not None
    for wrong in (
        None,
        info(2),
        info(1, st_dev=9),
        info(1, st_nlink=0),
        info(1, st_uid=12),
        info(1, st_mode=stat.S_IFREG | 0o644),
    ):
        assert pressure.observe(token, wrong, wrong) is None
    for unstable in (
        None,
        info(2),
        info(1, 16),
        info(1, st_ctime_ns=40),
        info(1, st_size=128),
        info(1, st_mtime_ns=10),
    ):
        assert pressure.observe(token, info(1), unstable) is None
    assert pressure.released(token, None) is None
    assert pressure.released(token, info(1)) is None
    assert pressure.released(token, info(2, st_nlink=0)) is None
    for invalid in (
        [gone(1)],
        [gone(1), None],
        [gone(1), gone(2, "c" * 32)],
        [token, gone(2)],
        [gone(1), gone(2), gone(3)],
    ):
        assert pressure.after_cleanup(failure(), removed=invalid, now=NOW) is None
    for end in (NOW - 1, NOW + 300):
        assert (
            pressure.after_cleanup(failure(), removed=[gone(1), gone(2)], now=end)
            is None
        )


def test_json_wait_is_bounded_and_never_a_grant():
    note = json.loads(json.dumps(advice()))
    assert wait(note)
    assert wait(note, available=19383)
    assert not wait(note, failed_attempt="c" * 32)
    assert not wait(note, failed_attempt=None)
    assert wait(note, now=NOW + 299)
    for changed in (
        dict(now=NOW + 300),
        dict(now=NOW - 1),
        dict(binding="c" * 64),
        dict(volume_dev=8),
        dict(hard_growth=4096),
        dict(available=19384),
        dict(available=11191),
        dict(floor=True),
        dict(reserved=-1),
        dict(ram_granted=True),
        dict(hard_ready=False),
        dict(hard_ready=1),
    ):
        assert not wait(note, **changed)
    for invalid in (
        None,
        {},
        note | {"until": NOW + 86400},
        note | {"unexpected": 0},
        note | {"extra_bytes": 513},
        note | {"version": True},
        note | {"attempt": "invalid"},
        note | {"hard_growth": 8192.0},
    ):
        assert not wait(invalid)
    assert note == advice()


def test_deadline_from_real_failures_only():
    prior = None
    for number, delay in enumerate((300, 600, 1200, 2400, 3600, 3600)):
        when = NOW if prior is None else prior["until"]
        attempt = f"{number:032x}"
        prior = advice(attempt=attempt, now=when, previous=prior)
        assert prior["until"] == when + delay
        assert advice(attempt=attempt, now=when + 1, previous=prior) is None
        assert wait(prior, now=when + 10, failed_attempt=attempt)
        assert not wait(prior, now=prior["until"], failed_attempt=attempt)
    assert advice(now=when - 1, previous=prior) is None
    reset = advice(now=when + 1, previous=prior | {"binding": "c" * 64})
    assert reset["until"] == when + 1 + 300
