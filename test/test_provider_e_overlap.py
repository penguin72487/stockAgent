import errno
import hashlib
import os

import pytest

from scripts import audit_provider_e_overlap as audit
from stockagent.data_sync import workspace_relocation as relocation


@pytest.fixture
def pair(tmp_path):
    c, e = tmp_path / "c", tmp_path / "e"
    c.mkdir()
    e.mkdir()
    c_file, e_file = c / "item", e / "item"
    c_file.write_bytes(b"original")
    e_file.write_bytes(b"original")
    c_sig = relocation.signature(c_file)
    os.utime(e_file, ns=(c_sig[4], c_sig[4]))
    descriptors = tuple(os.open(root, audit.DIR) for root in (c, e))
    try:
        yield c_file, e_file, c_sig, descriptors
    finally:
        for fd in descriptors:
            os.close(fd)


def result(pair, *, old_sig=None):
    c, e, signature, (c_fd, e_fd) = pair
    sha = hashlib.sha256(b"original").hexdigest()
    return audit.classify(c_fd, e_fd, "item", old_sig or signature, sha,
                          c.parent.stat().st_dev, e.parent.stat().st_dev)


def test_current_e_payload_is_read_even_with_matching_metadata(pair):
    assert result(pair)[0] == "reusable_bytes"
    _, e, signature, _ = pair
    e.write_bytes(b"changed!")
    os.utime(e, ns=(signature[4], signature[4]))
    assert result(pair)[0] == "requires_e_copy_hash_conflict"


def test_changed_c_generation_does_not_reuse_old_hash(pair):
    c, e, signature, _ = pair
    c.write_bytes(b"newdata!")
    e.write_bytes(b"newdata!")
    os.utime(c, ns=(signature[4], signature[4]))
    os.utime(e, ns=(signature[4], signature[4]))
    kind, _, sha = result(pair)
    assert kind == "reusable_bytes"
    assert sha == hashlib.sha256(b"newdata!").hexdigest()


def test_same_payload_with_changed_e_mtime_retains_metadata_difference(pair):
    _, e, signature, _ = pair
    os.utime(e, ns=(signature[4], signature[4] + 10_000_000))
    assert result(pair)[0] == "reusable_bytes_metadata_diff"


def test_new_kind_is_never_followed_when_compared(pair):
    _, e, _, _ = pair
    e.unlink()
    e.symlink_to("nowhere")
    assert result(pair)[0] == "requires_e_copy_type_conflict"


def test_changing_member_deferred_and_device_renumber_allowed(pair, monkeypatch):
    signature = pair[2].copy()
    signature[0] += 1
    assert result(pair, old_sig=signature)[0] == "reusable_bytes"

    def stale(*args):
        raise OSError(errno.ESTALE, "test generation change")

    monkeypatch.setattr(audit, "digest_member", stale)
    assert result(pair)[0] == "unstable_during_read"


def test_optional_parent_does_not_hide_errors_from_call_body(pair):
    c, _, _, (c_fd, _) = pair
    c_device = c.parent.stat().st_dev
    with audit.optional_parent(c_fd, "missing", c_device) as parent:
        assert parent is None
    with pytest.raises(FileNotFoundError):
        with audit.optional_parent(c_fd, "", c_device):
            raise FileNotFoundError(errno.ENOENT, "test filesystem error")
    with pytest.raises(ValueError, match="unsafe"):
        with audit.optional_parent(c_fd, "../other", c_device):
            pass
