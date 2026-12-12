"""The reuse audit must never share a writable or runtime inode."""
import hashlib
import json
import zipfile

import pytest

from scripts import audit_service_release_reuse as pilot
from stockagent.live import service_code_release as release
from test_service_code_release import prepare, workspace  # noqa: F401


@pytest.fixture
def pair(workspace, monkeypatch, tmp_path):
    # Run in the test filesystem even on workers with tiny /dev/shm mounts.
    ram = tmp_path / "scratch"
    ram.mkdir()
    monkeypatch.setattr(pilot, "_scratch_base", lambda: ram)
    base = prepare(workspace)
    (workspace / "stockagent/live/example.py").write_text("# changes only here\n")
    other = prepare(workspace)
    return base, other


def ids(pair):
    return [item.parent.name for item in pair]


def test_audit_restores_both_without_mutating_release_or_ingesting_env(workspace, pair, tmp_path):
    before = [release.frozen_generation(item) for item in pair]
    files = json.loads(pair[0].read_text())["code"]["files"]
    for _ in range(2):
        proof = pilot.audit(workspace, ids(pair))
        assert proof["distinct_member_keys"] == len(files) + 1
        assert proof["restored_members"] == 2 * len(files)
        assert proof["releases"][1]["reused_keys"] == len(files) - 1
        assert proof["production_bytes_reclaimed"] == 0
        assert proof["retirement_authorized"] is False
        assert not any((tmp_path / "scratch").iterdir())
        assert [release.frozen_generation(item) for item in pair] == before
        assert all(release.verify_frozen_source(item, workspace) for item in pair)


def test_same_bytes_with_changed_mode_keep_distinct_keys(workspace, pair):
    (workspace / "scripts/example.sh").chmod(0o755)
    probe = prepare(workspace)
    result = pilot.audit(workspace, ids([pair[1], probe]))
    assert result["releases"][1]["new_keys"] == 1


def test_mutation_detected_after_restore(workspace, pair, monkeypatch):
    verify = pilot.verify_source_release

    def tamper(receipt, destination):
        proof = verify(receipt, destination)
        receipt.chmod(0o644)
        return proof

    monkeypatch.setattr(pilot, "verify_source_release", tamper)
    with pytest.raises(ValueError, match="unsealed"):
        pilot.audit(workspace, ids(pair))


@pytest.mark.parametrize("mode", ["missing", "wrong-content"])
def test_rejects_corrupt_zip_even_if_whole_archive_sha_updated(workspace, pair, mode):
    receipt = pair[0]
    bundle = receipt.parent / "source.zip"
    with zipfile.ZipFile(bundle) as original:
        names = original.namelist()
    bundle.chmod(0o644)
    with zipfile.ZipFile(bundle, "w") as changed:
        for name in names:
            if name == names[0]:
                if mode == "missing":
                    continue
                path = workspace / "stockagent/live/example.py"
            else:
                path = receipt.parent / "source" / name
            changed.write(path, name)
    bundle.chmod(0o444)
    value = json.loads(receipt.read_bytes())
    value["source_bundle"]["sha256"] = hashlib.sha256(bundle.read_bytes()).hexdigest()
    receipt.chmod(0o644)
    receipt.write_text(json.dumps(value))
    receipt.chmod(0o444)
    with pytest.raises(ValueError, match="ZIP"):
        pilot.audit(workspace, ids(pair))


def test_bounded_pool_fails_without_preserving_partial_tree(workspace, pair, monkeypatch, tmp_path):
    monkeypatch.setattr(pilot, "POOL_LIMIT", 1)
    with pytest.raises(ValueError, match="budget"):
        pilot.audit(workspace, ids(pair))
    assert not any((tmp_path / "scratch").iterdir())


def test_symlinked_release_rejected(workspace, pair):
    fake = pair[0].parent.parent / "20251231T235959Z-ffffffffffff"
    fake.symlink_to(pair[0].parent, target_is_directory=True)
    with pytest.raises(ValueError, match="redirected"):
        pilot.audit(workspace, [fake.name, pair[1].parent.name])


def test_explicit_unique_bounded_selection_only(workspace, pair):
    name = ids(pair)[0]
    for group in ([], [name], [name, name], [name, "../" + name], [name] * 17):
        with pytest.raises(ValueError, match="unique release IDs"):
            pilot.audit(workspace, group)


@pytest.mark.parametrize("name", ["", ".", "..", "/a", "a//b", "./b", "a/../b", "a/.env", "a\\b"])
def test_invalid_member(name):
    with pytest.raises(ValueError, match="invalid code member"):
        pilot._member_name(name)
