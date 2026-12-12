import json
import os
from pathlib import Path
import sqlite3

import pytest

from test_offline_candidate import setup
from scripts import run_offline_replay_pair_migration as runner
from stockagent.data_sync import offline_candidate as reader, offline_replay_policy as policy
from stockagent.data_sync import offline_candidate_selection as selected
from stockagent.data_sync.desync_snapshots import SnapshotError


def fixture(tmp_path, monkeypatch):
    original, source, workspace, private = setup(tmp_path, monkeypatch)
    monkeypatch.setitem(policy.SINGLE_SOURCES, selected.DATASET, policy.SINGLE_SOURCES[original])
    monkeypatch.setitem(policy.SINGLE_SOURCES, selected.PARENT, policy.SINGLE_SOURCES[original])
    monkeypatch.setitem(policy.ENROLLED, selected.PARENT, source.name)
    monkeypatch.setattr(selected, 'SOURCE_ROOT', source.parent)
    monkeypatch.setattr(runner, 'ENROLLED', {selected.DATASET: source.name})
    (source/'shared').write_bytes(b'current service data')
    live = source.parent/'live-shared'
    os.link(source/'shared', live)
    return source, live, workspace, private


def test_partial_archive_retires_only_unique_names_and_restores_exact_subset(tmp_path, monkeypatch):
    source, live, workspace, private = fixture(tmp_path, monkeypatch)
    expected = (source/'data').read_bytes()
    (source/'nested').mkdir()
    (source/'nested/old').write_bytes(b'old nested value')
    original = runner.handoff_index_archive.prepare
    def prepare(*args, **kwargs):
        live.write_bytes(b'new live observations while independent archive runs')
        (source/'new-unselected').write_bytes(b'keep me')
        (source/'nested/new-unselected').write_bytes(b'keep unrelated child')
        return original(*args, **kwargs)
    monkeypatch.setattr(runner.handoff_index_archive, 'prepare', prepare)
    result = runner.migrate(selected.DATASET, workspace, private, {'minimum_free_bytes': 0})
    assert policy.completed(result, selected.DATASET)
    incomplete = json.loads(json.dumps(result))
    incomplete['source_selection'] = incomplete['reader_handoff']['source_selection'] = {}
    assert not policy.completed(incomplete, selected.DATASET)
    assert not (source/'data').exists()
    assert (source/'receipt.json').exists() and (source/'.download.lock').exists()
    assert (source/'shared').read_bytes() == live.read_bytes()
    assert live.stat().st_nlink == 2 and (source/'new-unselected').read_bytes() == b'keep me'
    assert (source/'COLD_SOURCE_PARTIAL.json').exists() and not (source/'COLD_SOURCE.json').exists()
    restored = reader.restore(private, workspace, selected.DATASET, result['reader_handoff'])
    assert restored['source_scope'] == 'independent_files_only' and restored['full_source_restore_ready'] is False
    root = Path(restored['target'])
    assert (root/'data').read_bytes() == expected
    assert not (root/'shared').exists() and not (root/'new-unselected').exists()
    assert (root/'nested/old').read_bytes() == b'old nested value'
    assert not (root/'nested/new-unselected').exists()
    assert (source/'nested/new-unselected').read_bytes() == b'keep unrelated child'
    result['reader_handoff']['source_scope'] = 'complete'
    with pytest.raises(SnapshotError, match='partial reader scope'):
        reader.restore(private, workspace, selected.DATASET, result['reader_handoff'])
    live.unlink()
    with pytest.raises(SnapshotError, match='partial archive requires composite'):
        reader.check_source(source, selected.PARENT)


def test_selection_cannot_expand_after_inventory(tmp_path, monkeypatch):
    source, live, workspace, private = fixture(tmp_path, monkeypatch)
    (source/'.download.lock').touch()
    index, proof = selected.hash_index(source, workspace/'index', guard=lambda: None, progress=lambda _: None)
    with sqlite3.connect(index) as db:
        db.execute("DELETE FROM files WHERE path='data'")
    with pytest.raises(SnapshotError, match='membership changed'):
        selected.validate(source, index, selected.DATASET, proof)
    assert (source/'data').exists() and live.stat().st_nlink == 2


def test_closed_alias_composite_verifies_all_components_and_resumes_both_alias_unlinks(tmp_path, monkeypatch):
    from contextlib import nullcontext
    import hashlib

    from scripts import verify_tw_closed_signal_prefix as signal_restore
    from stockagent.data_sync import offline_close_composite as composite
    from stockagent.data_sync import packed_snapshots as packed
    from stockagent.live import day_trade_maintenance

    source, live, workspace, private = fixture(tmp_path, monkeypatch)
    live.unlink()
    (source/'shared').unlink()
    ledger = source/'ledger'
    ledger.mkdir()
    donor = source.parent/selected.CLOSED_ALIAS_ROOT
    donor.mkdir()
    (donor/'different').write_bytes(b'retain unrelated sibling file')
    monkeypatch.setattr(selected, 'CLOSED_ALIAS_INODE', donor.stat().st_ino)
    monkeypatch.setitem(runner.ENROLLED, selected.PARENT, source.name)
    prefix = b'signal prefix\n'
    sha = hashlib.sha256(prefix).hexdigest()
    for name, content in [('remaining', b'exact shared data'), ('signals.jsonl', prefix)]:
        (ledger/name).write_bytes(content)
        os.link(ledger/name, donor/name)
    runner.migrate(selected.DATASET, workspace, private, {'minimum_free_bytes': 0})
    signal_dataset = 'tw-paper-closed-signal-recovery'
    signal_copy = tmp_path/'signal-copy'
    signal_copy.mkdir()
    (signal_copy/'prefix').write_bytes(prefix)
    signal = packed.publish_packed_snapshot(private, signal_dataset, signal_copy, node_id='test')
    reader.bind_reader(private, signal_dataset, signal.manifest_sha256, ledger/'signals.jsonl')
    marker = {'contract':'verified_D_prefix_retired_signal_aliases_v1', 'restore_only_signal_prefix':True,
              'complete_ledger_restore':False, 'selection':{'aliases':[str(ledger/'signals.jsonl'), str(donor/'signals.jsonl')],
              'snapshot_id':signal.manifest['snapshot_id'], 'D_manifest_sha256':signal.manifest_sha256,
              'logical_bytes':len(prefix), 'logical_sha256':sha,
              'original_metadata':{'mode':0o600, 'mtime_ns':(ledger/'signals.jsonl').stat().st_mtime_ns}}}
    (ledger/'signals.jsonl.cold-restore.json').write_text(json.dumps(marker))
    (ledger/'signals.jsonl').unlink()
    (donor/'signals.jsonl').unlink()
    monkeypatch.setattr(day_trade_maintenance, 'control_lease', lambda **_kw: nullcontext())
    def decode(size, digest, *, fixed_version, output=None, progress=None):
        assert (size,digest,fixed_version)==(len(prefix),sha,(signal.manifest['snapshot_id'],signal.manifest_sha256))
        if progress:
            progress(size,size)
        if output is not None:
            output.write(prefix)
        return {'independent_D_to_E_decode':True,'raw_materialized':output is not None,
                'logical_prefix_sha256':digest,'logical_prefix_bytes':size}
    monkeypatch.setattr(signal_restore, 'reconstruct_fixed', decode)
    real_unlink = Path.unlink
    def interrupted(path, *args, **kwargs):
        real_unlink(path, *args, **kwargs)
        if path == ledger/'remaining':
            raise OSError('interrupted after first exact alias unlink')
    with monkeypatch.context() as cut:
        cut.setattr(Path, 'unlink', interrupted)
        with pytest.raises(OSError, match='interrupted after first exact alias unlink'):
            runner.migrate(selected.PARENT, workspace, private, {'minimum_free_bytes': 0})
    assert (donor/'remaining').exists() and not (ledger/'remaining').exists()
    status = runner.migrate(selected.PARENT, workspace, private, {'minimum_free_bytes': 0})
    assert policy.completed(status, selected.PARENT) and status['C_retirement']['paired_names_removed']==2
    assert not (donor/'remaining').exists() and (donor/'different').read_bytes()==b'retain unrelated sibling file'
    assert (source/'COLD_SOURCE.json').exists() and (donor/'COLD_SOURCE_CLOSED_ALIASES.json').exists()
    desc = status['composite_reader']
    for name, content in [('ledger/remaining',b'exact shared data'),('ledger/signals.jsonl',prefix)]:
        restored = composite.restore(private, workspace, desc, member=name)
        assert Path(restored['target']).read_bytes() == content
    manifest_path = next(Path(path) for path in desc['fixed_D_generations'] if path.endswith('.json'))
    last = manifest_path.stat()
    os.utime(manifest_path, ns=(last.st_atime_ns, last.st_mtime_ns+1_000_000_000))
    with pytest.raises(SnapshotError, match='D objects changed after verification'):
        composite.require(private, desc, status['reader_handoff'])
    restored = composite.restore(private, workspace, desc, member='ledger/remaining')
    assert Path(restored['target']).read_bytes() == b'exact shared data'


def test_new_hardlink_on_selected_member_blocks_archive(tmp_path, monkeypatch):
    source, live, workspace, private = fixture(tmp_path, monkeypatch)
    original = runner.handoff_index_archive.prepare
    def prepare(*args, **kwargs):
        os.link(source/'data', source.parent/'new-live-alias')
        return original(*args, **kwargs)
    monkeypatch.setattr(runner.handoff_index_archive, 'prepare', prepare)
    with pytest.raises(SnapshotError, match='selected source generation changed'):
        runner.migrate(selected.DATASET, workspace, private, {'minimum_free_bytes': 0})
    assert (source/'data').exists() and (source/'shared').exists()


def test_resume_after_selected_unlink_preserves_live_names(tmp_path, monkeypatch):
    source, live, workspace, private = fixture(tmp_path, monkeypatch)
    unlink = Path.unlink
    def interrupted(path, *args, **kwargs):
        result = unlink(path, *args, **kwargs)
        if path == source/'data':
            raise OSError('power loss after selected unlink')
        return result
    monkeypatch.setattr(Path, 'unlink', interrupted)
    with pytest.raises(OSError, match='power loss'):
        runner.migrate(selected.DATASET, workspace, private, {'minimum_free_bytes': 0})
    monkeypatch.setattr(Path, 'unlink', unlink)
    result = runner.migrate(selected.DATASET, workspace, private, {'minimum_free_bytes': 0})
    assert policy.completed(result, selected.DATASET) and live.stat().st_nlink == 2
    assert (source/'receipt.json').exists()


def test_active_recovery_reference_blocks_selected_retirement(tmp_path, monkeypatch):
    source, live, workspace, private = fixture(tmp_path, monkeypatch)
    publish = runner.index_archive_publish.publish
    def published(*args, **kwargs):
        result = publish(*args, **kwargs)
        def held(*_):
            raise BlockingIOError('active recovery reference')
        monkeypatch.setattr(runner, '_consumer_guard', held)
        return result
    monkeypatch.setattr(runner.index_archive_publish, 'publish', published)
    with pytest.raises(BlockingIOError, match='active recovery'):
        runner.migrate(selected.DATASET, workspace, private, {'minimum_free_bytes': 0})
    assert (source/'data').exists() and live.stat().st_nlink == 2
