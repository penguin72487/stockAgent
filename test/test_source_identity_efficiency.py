"""Unchanged source identities stay exact; every mutation still invalidates reuse."""
import hashlib
import json
import os
from pathlib import Path

import pytest

from scripts import validate_training_sources as gates
from scripts import shioaji_minute_backfill_state as source_state
from stockagent.data_sync.desync_snapshots import SnapshotError


def reference_tree(root):
    digest = hashlib.sha256()
    selected = root.resolve(strict=True)
    for directory, dirs, names in os.walk(root, followlinks=False):
        dirs.sort()
        for name in dirs:
            if (Path(directory)/name).is_symlink():
                raise SnapshotError('symlinked directory')
        for name in sorted(names):
            path = Path(directory)/name
            if path.is_symlink() and not path.resolve(strict=True).is_relative_to(selected):
                raise SnapshotError('escape')
            digest.update(json.dumps([str(path.relative_to(root)), gates.signature(path)],
                                     separators=(',', ':')).encode())
            digest.update(b'\n')
    return digest.hexdigest()


def fixture(tmp_path, monkeypatch):
    root = tmp_path/'source'; root.mkdir()
    (root/'download_summary.json').write_text('{}')
    (root/'download_report.csv').write_text('symbol,status\n')
    (root/'raw').write_bytes(b'original')
    entry = {'source': str(root), 'validation_gate': {'kind': 'stock_minute_source'}}
    calls = []
    def parse(_root):
        calls.append(1)
        return hashlib.sha256((_root/'raw').read_bytes()).hexdigest()
    monkeypatch.setattr(source_state, 'source_fingerprint', parse)
    monkeypatch.setattr(gates, '_SOURCE_IDENTITIES', gates.OrderedDict())
    return root, entry, calls


def test_native_tree_preserves_original_byte_order_and_link_policy(tmp_path):
    for name in ['a2/f', 'a/2', 'a/1', 'z', 'a0', 'empty/.other/中文', 'space b/has space']:
        path = tmp_path/name; path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(name.encode())
    (tmp_path/'emptydir').mkdir()
    (tmp_path/'alias').symlink_to(tmp_path/'a/1')
    assert gates.tree_signature(tmp_path) == reference_tree(tmp_path)
    (tmp_path/'directory-alias').symlink_to(tmp_path/'a')
    with pytest.raises(SnapshotError):gates.tree_signature(tmp_path)


@pytest.mark.parametrize('mutation', ['same_mtime_bytes', 'replace', 'add', 'remove', 'control', 'mode'])
def test_cached_identity_rescans_the_complete_native_tree(mutation, tmp_path, monkeypatch):
    root, entry, calls = fixture(tmp_path, monkeypatch)
    original = gates._identity(entry, tmp_path)
    assert gates._identity(entry, tmp_path) == original and calls == [1]
    stat = (root/'raw').stat()
    if mutation == 'same_mtime_bytes':
        (root/'raw').write_bytes(b'different'); os.utime(root/'raw', ns=(stat.st_atime_ns, stat.st_mtime_ns))
    elif mutation == 'replace':
        (root/'replacement').write_bytes(b'original'); (root/'replacement').replace(root/'raw')
    elif mutation == 'add':
        (root/'extra').write_text('new')
    elif mutation == 'remove':
        (root/'download_report.csv').unlink()
        with pytest.raises(OSError):gates._identity(entry, tmp_path)
        return
    elif mutation == 'control':
        (root/'download_summary.json').write_text('{"changed":true}')
    else:
        (root/'raw').chmod(0o400)
    assert gates._identity(entry, tmp_path) != original and len(calls) == 2


def test_cached_signature_is_identical_to_prior_contract(tmp_path, monkeypatch):
    root, entry, calls = fixture(tmp_path, monkeypatch)
    value = {'summary': gates.sha256_file(root/'download_summary.json'),
             'report': gates.sha256_file(root/'download_report.csv'),
             'members': hashlib.sha256((root/'raw').read_bytes()).hexdigest(),
             'native_tree_signature': reference_tree(root)}
    expected = hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()
    assert gates._identity(entry, tmp_path) == expected
    assert gates._identity(entry, tmp_path) == expected and len(calls) == 1


def test_changed_catalog_while_first_decoding_never_enters_cache(tmp_path, monkeypatch):
    root, entry, _calls = fixture(tmp_path, monkeypatch)
    def changing(_root):
        (root/'new-member').write_text('concurrent data')
        return 'a'*64
    monkeypatch.setattr(source_state, 'source_fingerprint', changing)
    with pytest.raises(SnapshotError, match='during semantic identity capture'):
        gates._identity(entry, tmp_path)
    assert not gates._SOURCE_IDENTITIES


def test_tree_error_is_never_silently_omitted(tmp_path, monkeypatch):
    (tmp_path/'unreadable').mkdir()
    scan = gates.os.scandir
    def denied(path):
        if Path(path).name == 'unreadable':raise PermissionError('denied')
        return scan(path)
    monkeypatch.setattr(gates.os, 'scandir', denied)
    with pytest.raises(PermissionError):gates.tree_signature(tmp_path)


def test_cache_is_bounded_and_does_not_mix_sources(tmp_path, monkeypatch):
    root, entry, calls = fixture(tmp_path, monkeypatch)
    for i in range(gates._SOURCE_IDENTITY_CACHE_SIZE+2):
        (root/'raw').write_text(str(i))
        gates._identity(entry, tmp_path)
    assert len(gates._SOURCE_IDENTITIES) == gates._SOURCE_IDENTITY_CACHE_SIZE
    assert len(calls) == gates._SOURCE_IDENTITY_CACHE_SIZE+2
