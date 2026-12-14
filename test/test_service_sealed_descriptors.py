"""Synthetic tests for sealed service directory descriptors. No service, Git or owner controls."""

import errno
import hashlib
import json
import os
import threading
from types import SimpleNamespace
import zipfile

import pytest

from stockagent import runtime_identity as runtime
from stockagent.live import service_code_release as owner


REAL_BUDGET = owner._can_pin_directories
FIELDS = (
    "st_dev",
    "st_ino",
    "st_mode",
    "st_nlink",
    "st_size",
    "st_mtime_ns",
    "st_ctime_ns",
)
TARGET = "stockagent/child/probe.py"


def fds():
    return {
        int(n)
        for n in os.listdir("/proc/self/fd")
        if os.path.lexists("/proc/self/fd/" + n)
    }


@pytest.fixture
def sample(tmp_path, monkeypatch, request):
    monkeypatch.setattr(owner, "_can_pin_directories", lambda: True)
    root = tmp_path / "repo"
    release = root / "artifacts/operations/service_code_releases/example"
    source = release / "source"
    source.mkdir(parents=True)
    bundle = release / "source.zip"
    files = {}
    total = getattr(request, "param", 5)
    names = [
        owner.ENTRYPOINT,
        owner.FORMAL_HISTORY_ENTRYPOINT,
        owner.PUBLIC_ENTRYPOINT,
        "downloader/probe.txt",
        TARGET,
    ]
    names.extend(f"stockagent/child/item-{n}.py" for n in range(total - len(names)))
    with zipfile.ZipFile(bundle, "w") as stream:
        for name in names:
            path = source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(name.encode())
            stream.writestr(name, name.encode())
            files[name] = hashlib.sha256(name.encode()).hexdigest()
    for name, kind, _ in owner.LIVE_INPUTS:
        p = source / owner.SERVICE_DIR / name
        p.touch() if kind == "file" else p.mkdir()
    receipt = release / "release.json"
    doc = dict(
        schema_version=1,
        state="built",
        code=dict(
            git_head="fixture", files=files, source_sha256=owner.identity_sha256(files)
        ),
        service_namespace=owner.namespace_contract(root),
        source_bundle=dict(
            file=bundle.name,
            files=files,
            sha256=hashlib.sha256(bundle.read_bytes()).hexdigest(),
        ),
    )
    receipt.write_text(json.dumps(doc))
    for p in release.rglob("*"):
        p.chmod(0o555 if p.is_dir() else 0o444)
    release.chmod(0o555)
    baseline = fds()
    assert owner.verify_frozen_source(receipt, root)["verified_file_count"] == total
    assert fds() == baseline
    try:
        yield root, receipt, source / TARGET
    finally:
        for directory in [
            release,
            *(p for p in release.rglob("*") if p.is_dir() and not p.is_symlink()),
        ]:
            directory.chmod(0o755)
        leaked = fds() - baseline
        assert not leaked, f"{len(leaked)} leaked descriptors"


@pytest.mark.parametrize(
    "fault",
    [
        "leaf_symlink",
        "fifo",
        "directory",
        "hardlink",
        "same_bytes",
        "parent_redirect",
        "redirect_restored",
        "post_hash",
        "before_stream",
        "open_error",
        "dup_error",
    ],
)
def test_pinned_leaf_rejects_swap_without_retry(sample, monkeypatch, fault):
    root, receipt, member = sample
    orig_open, orig_digest, orig_dup, orig_fdopen = (
        os.open,
        hashlib.file_digest,
        os.dup,
        os.fdopen,
    )
    original = member.stat()
    other = root / "other"
    other.mkdir()
    outsider = other / member.name
    outsider.write_bytes(member.read_bytes())
    outsider.chmod(0o444)
    fired, seen_original = [], []
    monkeypatch.setattr(
        owner,
        "verify_source_release",
        lambda *a, **k: pytest.fail("retry after failure"),
    )

    def moved():
        member.parent.chmod(0o755)
        member.unlink()
        if fault == "fifo":
            os.mkfifo(member, 0o444)
        elif fault == "leaf_symlink":
            member.symlink_to(outsider)
        elif fault == "hardlink":
            member.hardlink_to(outsider)
        elif fault == "directory":
            member.mkdir(mode=0o555)
        else:
            member.write_bytes(outsider.read_bytes())
            member.chmod(0o444)
        member.parent.chmod(0o555)

    def intercept(path, flags, *args, **kw):
        if path == member.name and kw.get("dir_fd") is not None:
            assert flags & os.O_NOFOLLOW
            if not flags & os.O_NONBLOCK:
                pytest.fail("blocking FIFO open")
            fired.append(1)
            if fault == "open_error":
                raise PermissionError(errno.EACCES, "simulated refusal")
            if fault in {"parent_redirect", "redirect_restored"}:
                parent = member.parent
                saved = parent.with_name("held")
                parent.parent.chmod(0o755)
                parent.rename(saved)
                parent.symlink_to(other, target_is_directory=True)
                fd = orig_open(path, flags, *args, **kw)
                assert os.path.samestat(os.fstat(fd), original)
                seen_original.append(True)
                if fault == "redirect_restored":
                    parent.unlink()
                    saved.rename(parent)
                parent.parent.chmod(0o555)
                return fd
            if fault not in {"post_hash", "before_stream"}:
                moved()
        return orig_open(path, flags, *args, **kw)

    def after(stream, *a, **k):
        result = orig_digest(stream, *a, **k)
        if fault == "post_hash" and os.path.samestat(
            original, os.fstat(stream.fileno())
        ):
            moved()
        return result

    def duplicate(fd):
        if fault == "dup_error":
            fired.append(1)
            if len(fired) == 3:
                raise OSError(errno.EMFILE, "simulated descriptor limit")
        return orig_dup(fd)

    def fdopen(fd, *a, **k):
        if fault == "before_stream" and os.path.samestat(original, os.fstat(fd)):
            raise OSError(errno.ENOMEM, "simulated stream setup failure")
        return orig_fdopen(fd, *a, **k)

    monkeypatch.setattr(os, "open", intercept)
    monkeypatch.setattr(os, "dup", duplicate)
    monkeypatch.setattr(os, "fdopen", fdopen)
    monkeypatch.setattr(hashlib, "file_digest", after)
    with pytest.raises((ValueError, OSError, RuntimeError)) as error:
        owner.verify_frozen_source(receipt, root)
    assert fired == [1] * (3 if fault == "dup_error" else 1)
    if fault in {"parent_redirect", "redirect_restored"}:
        assert seen_original == [True] and "changed" in str(error.value)
    if fault in {"open_error", "dup_error", "before_stream", "leaf_symlink"}:
        assert (
            error.value.errno
            == {
                "open_error": errno.EACCES,
                "dup_error": errno.EMFILE,
                "before_stream": errno.ENOMEM,
                "leaf_symlink": errno.ELOOP,
            }[fault]
        )
    if fault == "directory":
        assert "changed before observation" in str(error.value)
    if fault in {"fifo", "hardlink"}:
        assert "mutable, linked or escaped" in str(error.value)
    if fault in {"same_bytes", "post_hash"}:
        assert "changed" in str(error.value) or "mutable, linked" in str(error.value)


@pytest.mark.parametrize("field", FIELDS)
@pytest.mark.parametrize("phase", ["before", "after"])
def test_all_seven_fields_bound_to_first_inventory(sample, monkeypatch, phase, field):
    root, receipt, member = sample
    expected = member.stat()
    original = os.fstat
    changed = []
    count = 0

    def modify(fd, *args, **kw):
        nonlocal count
        info = original(fd, *args, **kw)
        if os.path.samestat(expected, info):
            count += 1
            if count == (1 if phase == "before" else 2):
                changed.append(field)
                values = {key: getattr(info, key) for key in FIELDS}
                values[field] += 1
                return SimpleNamespace(**values)
        return info

    monkeypatch.setattr(os, "fstat", modify)
    with pytest.raises((ValueError, RuntimeError), match="changed |mutable, linked"):
        owner.verify_frozen_source(receipt, root)
    assert changed == [field]


@pytest.mark.parametrize(
    "name",
    [
        "",
        ".",
        "..",
        "/abs",
        "../member",
        "./member",
        "stockagent//child/probe.py",
        "stockagent/child",
        "escaped\\name",
        "stockagent/child/missing.py",
    ],
)
def test_exact_member_path_required(sample, monkeypatch, name):
    root, receipt, member = sample
    value = json.loads(receipt.read_bytes())
    digest = value["code"]["files"][TARGET]
    value["code"]["files"][name] = value["source_bundle"]["files"][name] = digest
    value["code"]["source_sha256"] = owner.identity_sha256(value["code"]["files"])
    receipt.chmod(0o644)
    receipt.write_text(json.dumps(value))
    receipt.chmod(0o444)
    with pytest.raises(ValueError, match="escapes repository"):
        owner.verify_frozen_source(receipt, root)


@pytest.mark.parametrize("enabled,limit", [(False, 128), (True, 1), (True, 128)])
def test_default_or_directory_limit_selects_original_before_any_digest(
    sample, monkeypatch, enabled, limit
):
    root, receipt, member = sample
    monkeypatch.setattr(owner, "_can_pin_directories", lambda: enabled)
    monkeypatch.setattr(owner, "_MAX_FROZEN_DESCRIPTORS", limit)
    opened = fds()
    original = owner.verify_source_release
    selected = []

    def fallback(*a, **k):
        assert fds() == opened
        selected.append(True)
        return original(*a, **k)

    monkeypatch.setattr(owner, "verify_source_release", fallback)
    assert owner.verify_frozen_source(receipt, root)["verified_file_count"] == 5
    assert selected == ([] if enabled and limit == 128 else [True])
    assert fds() == opened
    member.chmod(0o644)
    member.write_bytes(b"altered")
    member.chmod(0o444)
    with pytest.raises(ValueError, match="source mismatch"):
        owner.verify_frozen_source(receipt, root)


@pytest.mark.parametrize("sample", [65], indirect=True)
def test_parallel_digest_error_joins_workers_before_fd_release(sample, monkeypatch):
    root, receipt, member = sample
    original = hashlib.file_digest
    threads = set(threading.enumerate())
    observed = []
    expected = member.stat()

    def fail_one(stream, *a, **kw):
        if os.path.samestat(expected, os.fstat(stream.fileno())):
            observed.append(threading.current_thread().name)
            raise OSError(errno.EIO, "simulated digest failure")
        return original(stream, *a, **kw)

    monkeypatch.setattr(hashlib, "file_digest", fail_one)
    monkeypatch.setattr(
        owner,
        "verify_source_release",
        lambda *a, **kw: pytest.fail("unexpected digest retry"),
    )
    with pytest.raises(OSError, match="simulated digest failure"):
        owner.verify_frozen_source(receipt, root)
    assert len(observed) == 1 and observed[0].startswith("release-source-SHA")
    assert set(threading.enumerate()) == threads


def test_real_pin_budget_closes_all_descriptors_before_original_verifier(
    sample, monkeypatch
):
    root, receipt, member = sample
    assert owner._MAX_FROZEN_DESCRIPTORS == 128
    member.parent.chmod(0o755)
    for n in range(130):
        (member.parent / f"d{n}").mkdir(mode=0o555)
    member.parent.chmod(0o555)
    before, pins = fds(), []
    duplicate = os.dup
    original = owner.verify_source_release

    def record(fd):
        pins.append(duplicate(fd))
        return pins[-1]

    def fallback(*a, **kw):
        assert fds() == before
        assert len(set(pins)) == 128
        return original(*a, **kw)

    monkeypatch.setattr(os, "dup", record)
    monkeypatch.setattr(owner, "verify_source_release", fallback)
    assert owner.verify_frozen_source(receipt, root)["verified_file_count"] == 5
    assert len(pins) == 128 and fds() == before


@pytest.mark.parametrize("entry", ("enrollment", "digest", "receipt", "copy"))
@pytest.mark.parametrize("fault", ("directory", "fdopen", "fstat", "blocking"))
def test_source_descriptor_closed_on_reader_failure(
    tmp_path, monkeypatch, entry, fault
):
    path = tmp_path / "configs/training_rescue.json"
    path.parent.mkdir()
    path.write_bytes(
        b'{"contract":"stockagent.training_rescue.v1","schema_version":1,"windows_distribution":"Test"}'
    )
    path.chmod(0o600)
    original, opened, reached = os.open, [], []
    stream, info, blocking = os.fdopen, os.fstat, os.set_blocking

    def observe(name, flags, *a, **kw):
        if name == path:
            assert flags & os.O_NONBLOCK and flags & os.O_NOFOLLOW
            if fault == "directory":
                path.unlink()
                path.mkdir()
            opened.append(original(name, flags, *a, **kw))
            return opened[-1]
        return original(name, flags, *a, **kw)

    def inject(func, step):
        def wrapper(fd, *a, **kw):
            if fd in opened:
                if step == "fdopen":
                    assert fault != "directory"
                    assert kw.get("closefd") is False and os.get_blocking(fd)
                if step == fault:
                    reached.append(step)
                    raise OSError(errno.EIO, "injected")
            return func(fd, *a, **kw)

        return wrapper

    calls = {
        "enrollment": lambda: runtime.enrolled_wsl_distribution(tmp_path, environ={}),
        "digest": lambda: runtime.stable_source_sha256(
            tmp_path, "configs/training_rescue.json"
        ),
        "receipt": lambda: runtime.read_regular_bytes(path),
        "copy": lambda: owner._read_source_bytes(path),
    }
    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe)
        patch.setattr(os, "fdopen", inject(stream, "fdopen"))
        patch.setattr(os, "fstat", inject(info, "fstat"))
        patch.setattr(os, "set_blocking", inject(blocking, "blocking"))
        try:
            with pytest.raises((ValueError, OSError)) as caught:
                calls[entry]()
        finally:
            assert len(opened) == 1
            try:
                info(opened[0])
            except OSError as exc:
                assert exc.errno == errno.EBADF
            else:
                os.close(opened[0])
                pytest.fail("reader leaked file descriptor")
    if fault == "directory":
        assert isinstance(caught.value, ValueError)
    else:
        assert reached == [fault] and caught.value.errno == errno.EIO


@pytest.mark.parametrize(
    "soft,available", [(64, False), (256, False), (4096, True), (-1, True)]
)
def test_pin_decision_accounts_for_descriptor_limit(monkeypatch, soft, available):
    import resource

    monkeypatch.setattr(resource, "getrlimit", lambda limit: (soft, soft))
    assert owner._can_pin_directories() is available


def test_crowded_process_uses_original_reader_before_duplicating(sample, monkeypatch):
    import resource

    root, receipt, member = sample
    monkeypatch.setattr(owner, "_can_pin_directories", REAL_BUDGET)
    monkeypatch.setattr(resource, "getrlimit", lambda limit: (320, 320))
    monkeypatch.setattr(os, "dup", lambda fd: pytest.fail("unexpected directory pin"))
    assert owner.verify_frozen_source(receipt, root)["verified_file_count"] == 5
