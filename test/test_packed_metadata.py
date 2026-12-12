from __future__ import annotations

import hashlib
import io
import json
import os
import random
import sqlite3
import zipfile
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock, current_thread
from pathlib import Path

import pytest

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_metadata import MetadataRows


@pytest.fixture(autouse=True)
def isolated_scratch(tmp_path, monkeypatch):
    """Semantic tests never write to the host's enrolled workspace."""
    from stockagent.data_sync import packed_metadata as metadata, workspace_volume
    root = tmp_path / 'metadata-scratch'
    root.mkdir()
    monkeypatch.setattr(metadata, 'METADATA_SCRATCH_ROOT', root)
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', tmp_path / 'not-enrolled')
    return root


def test_volatile_index_preserves_rows_and_enforces_page_limit(isolated_scratch):
    rows = [{'path': f'sample/{index:03d}', 'kind': 'file', 'size': index} for index in range(80)]
    with MetadataRows(dict, dict, memory_rows=1, volatile_index_bytes=128*1024) as metadata:
        metadata.extend(reversed(rows))
        assert list(metadata) == rows
        assert metadata.lookup('sample/040') == rows[40]
        assert metadata.census_index() is None
        assert metadata.serialized_rows_bound() >= sum(len(json.dumps(row)) for row in rows)
        assert not list(isolated_scratch.iterdir())
        with pytest.raises(sqlite3.Error) as failure:
            metadata.append({'path':'extra', 'kind':'file', 'payload':'x'*(256*1024)})
        assert failure.value.sqlite_errorcode == sqlite3.SQLITE_FULL


def test_bybit_public_metadata_budget_admits_both_bound_indexes(monkeypatch):
    from stockagent.data_sync import packed_sqlite_delta

    gib = 1024**3
    assert packed.local_migration_metadata_plan('bybit') == (8*gib, 4*gib)
    monkeypatch.setattr(packed_sqlite_delta, 'resident_memory_headroom', lambda: 24*gib-1)
    assert not packed.local_migration_metadata_ram_ready('bybit')
    assert packed.local_migration_metadata_ram_ready('binance')
    monkeypatch.setattr(packed_sqlite_delta, 'resident_memory_headroom', lambda: 24*gib)
    assert packed.local_migration_metadata_ram_ready('bybit')
    assert not packed.local_migration_metadata_ram_ready('unknown')


@pytest.mark.parametrize('limit', [1, 32768])
def test_path_kind_index_matches_full_projection_without_json_work(monkeypatch, limit):
    from stockagent.data_sync import packed_metadata as metadata
    values = [{'path': path, 'kind': kind} for path, kind in [
        ('root', 'directory'), ('root/a', 'file'), ('root/link', 'symlink'),
        ('雪', 'file'), ('é', 'directory'), ('surrogate\udcff', 'file'), ('Case', 'file')]]
    with MetadataRows(dict, dict, memory_rows=limit) as original:
        original.extend(values)
        expected = {row['path']: original.lookup(row['path']) for row in values}
    with monkeypatch.context() as patch:
        patch.setattr(metadata.json, 'dumps', lambda *_a, **_kw: pytest.fail('path/type encoded JSON'))
        patch.setattr(metadata.json, 'loads', lambda *_a, **_kw: pytest.fail('path/type decoded JSON'))
        with metadata.PathKindIndex(memory_rows=limit) as indexed:
            indexed.extend(iter(values))
            assert len(indexed) == len(values)
            assert {row['path']: indexed.lookup(row['path']) for row in values} == expected
            assert indexed.lookup('case') is None and indexed.lookup('missing') is None
            assert indexed.lookup('root/link')['kind'] != 'file'
            scratch = Path(indexed._rows._scratch.name) if indexed._rows.spilled else None
    if scratch is not None:
        assert not scratch.exists()


@pytest.mark.parametrize('bad', [{'path': 'x', 'kind': 'file', 'size': 2},
                                  {'path': 'x', 'kind': 'unknown'},
                                  {'path': b'x', 'kind': 'file'}, {}])
def test_path_kind_index_never_claims_to_store_full_source_metadata(bad):
    from stockagent.data_sync.packed_metadata import PathKindIndex
    with PathKindIndex(memory_rows=1) as indexed:
        with pytest.raises(ValueError, match='exact projection'):
            indexed.extend([bad])


def test_spill_uses_enrolled_e_and_retains_native_reserve(tmp_path, monkeypatch):
    from stockagent.data_sync import workspace_volume
    enrollment = tmp_path / 'enrollment.json'
    enrollment.write_text('{}')
    verify = tmp_path / 'e-verify'
    verify.mkdir()
    admissions = []
    reserve = 32 * 1024**3
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {'minimum_free_bytes': reserve})
    monkeypatch.setattr(workspace_volume, 'admit', lambda amount, **_: admissions.append(amount))
    monkeypatch.setattr(workspace_volume, 'path', lambda kind, **_: verify if kind == 'verify' else None)
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend([record('b'), record('a')])
        scratch = Path(rows._scratch.name)
        assert scratch.parent == verify and rows._scratch_reserve == reserve
        assert [r['path'] for r in rows] == ['a', 'b']
        assert admissions == [0]
        rows._check_space()
        assert admissions == [0]  # No per-row native probe.
        rows._next_physical_check = 0
        rows._check_space()
        assert admissions == [0, 0]
        from stockagent.data_sync import packed_metadata as metadata
        from types import SimpleNamespace
        allocated = (scratch / "index.sqlite").stat().st_blocks * 512
        monkeypatch.setattr(metadata.shutil, "disk_usage", lambda _: SimpleNamespace(free=reserve - 1))
        with pytest.raises(metadata.MetadataWorkspaceCapacity) as error:
            rows._check_space()
        assert error.value.minimum_free_bytes == reserve
        assert error.value.available_bytes == reserve - 1
        assert error.value.requested_growth_bytes > allocated
    assert not scratch.exists()


def test_compact_spill_preserves_legacy_rows_and_escaped_paths():
    values = [{'path':name, 'kind':'file', 'census_order':index, 'size':1}
              for index, name in enumerate(('ordinary', 'quote"', 'new\nline', '日期', 'byte\udcff'))]
    legacy = values[0]
    with MetadataRows(lambda entry: entry, dict, memory_rows=1) as rows:
        rows.extend(values)
        assert 'path' not in json.loads(rows._db.execute('SELECT data FROM entries WHERE path=?',
                                  (b'ordinary',)).fetchone()[0])
        assert rows.lookup('ordinary') == legacy
        assert rows.lookup('byte\udcff') == values[-1]
        rows._db.execute('UPDATE entries SET data=? WHERE path=?', (json.dumps(legacy), b'ordinary'))
        assert list(rows.in_census_order()) == values
        expected = sorted(values, key=lambda row: row['path'])
        assert list(rows.in_publication_order()) == list(rows.in_portable_walk_order()) == expected
        assert rows.take_file_hint('ordinary') == legacy


@pytest.mark.parametrize('broken_enrollment', [False, True])
def test_enrolled_e_admission_failure_never_creates_a_c_index(tmp_path, monkeypatch, isolated_scratch, broken_enrollment):
    from stockagent.data_sync import workspace_volume
    enrollment = tmp_path / 'enrollment.json'
    if broken_enrollment:
        enrollment.symlink_to(tmp_path / 'missing')
    else:
        enrollment.write_text('{}')
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(workspace_volume, 'configuration', lambda: {'minimum_free_bytes': 32 * 1024**3})
    def refuse(*_, **__):
        raise SnapshotError('missing or changed enrolled E')
    monkeypatch.setattr(workspace_volume, 'admit', refuse)
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        with pytest.raises(SnapshotError, match='enrolled E'):
            rows.extend([record('a'), record('b')])
        assert rows._db is None and rows._scratch is None
    assert not list(isolated_scratch.iterdir())


def test_spill_stops_before_crossing_its_local_reserve(monkeypatch):
    from stockagent.data_sync import packed_metadata as metadata
    from types import SimpleNamespace
    monkeypatch.setattr(metadata.shutil, 'disk_usage', lambda _: SimpleNamespace(free=255 * 1024**2))
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        with pytest.raises(OSError, match='free-space reserve'):
            rows.extend([record('a'), record('b')])
        assert rows._scratch is None


@pytest.fixture
def failed_metadata_index(tmp_path, monkeypatch):
    from stockagent.data_sync import packed_metadata as metadata
    temporary = tmp_path / 'temporary'
    temporary.mkdir()
    monkeypatch.setattr(metadata, 'METADATA_SCRATCH_ROOT', temporary)
    scratch = temporary / 'stockagent-packed-metadata-abcdefgh'
    scratch.mkdir(mode=0o700)
    index = scratch / 'index.sqlite'
    with sqlite3.connect(index) as db:
        db.execute('CREATE TABLE entries (path BLOB PRIMARY KEY, kind TEXT NOT NULL, '
                   'size INTEGER NOT NULL, object_sha TEXT, bucket INTEGER, data TEXT NOT NULL) WITHOUT ROWID')
        db.execute('INSERT INTO entries VALUES (?,?,?,?,?,?)',
                   (b'raw.bin', 'file', 7, None, None, json.dumps(record('raw.bin'))))
    db.close()
    index.chmod(0o600)
    operation = tmp_path / 'operation'
    attempt = operation / 'attempts/dataset/old-attempt.json'
    attempt.parent.mkdir(parents=True)
    attempt.write_text(json.dumps({'attempt_id': attempt.stem, 'state': 'waiting_retry',
        'error_type': 'OSError', 'error': f"[Errno 24] Too many open files: '{scratch}'",
        'finished_at_utc': '2026-10-18T00:00:00+00:00', 'owner_activity_id': 'old-owner'}))
    (operation / 'plan.json').write_text(json.dumps({'contract':'all_catalog_incremental_migration_v1',
        'plan_sha256':'fixed', 'catalog':[{'dataset':'dataset'}]}))
    (operation / 'progress.json').write_text(json.dumps({'plan_sha256':'fixed',
        'runtime_owner':{'activity_id':'new-owner'}}))
    return metadata, scratch, attempt, tmp_path / 'receipt.json'


def test_explicit_superseded_metadata_index_can_be_planned_and_retired(failed_metadata_index):
    metadata, scratch, attempt, receipt = failed_metadata_index
    plan = metadata.plan_failed_metadata_scratch(scratch, attempt)
    assert scratch.is_dir() and not receipt.exists()
    assert plan['state'] == 'eligible' and plan['index']['sha256']
    result = metadata.retire_failed_metadata_scratch(plan, receipt)
    assert result['state'] == 'retired' and not scratch.exists()
    assert result['allocated_bytes_reclaimed'] == plan['index']['allocated']
    assert result['source_data_files_deleted'] == result['cold_objects_deleted'] == 0
    assert json.loads(receipt.read_text()) == result
    assert attempt.exists()  # All provenance and operation journals survive.


def test_e_index_retirement_uses_original_provenance_without_space_admission(failed_metadata_index, monkeypatch, tmp_path):
    from stockagent.data_sync import workspace_volume
    metadata, scratch, attempt, receipt = failed_metadata_index
    monkeypatch.setattr(metadata, 'METADATA_SCRATCH_ROOT', tmp_path / 'legacy-var-tmp')
    enrollment = tmp_path / 'enrollment.json'
    enrollment.write_text('{}')
    monkeypatch.setattr(workspace_volume, 'ENROLLMENT', enrollment)
    monkeypatch.setattr(workspace_volume, 'path', lambda kind: scratch.parent if kind == 'verify' else None)
    def no_write_admission(*_, **__):
        raise AssertionError('retiring an exact disposable index must not demand free space')
    monkeypatch.setattr(workspace_volume, 'admit', no_write_admission)
    plan = metadata.plan_failed_metadata_scratch(scratch, attempt)
    assert metadata.retire_failed_metadata_scratch(plan, receipt)['state'] == 'retired'


@pytest.mark.parametrize('defect', ['extra_member','shared','symlink','wrong_schema','unknown_origin','same_owner'])
def test_metadata_cleanup_refuses_unknown_shared_redirected_and_live_scope(failed_metadata_index, defect):
    metadata, scratch, attempt, receipt = failed_metadata_index
    index = scratch / 'index.sqlite'
    if defect == 'extra_member':
        (scratch / 'source.parquet').write_bytes(b'must preserve')
    elif defect == 'shared':
        os.link(index, scratch.parent / 'retained.sqlite')
    elif defect == 'symlink':
        index.rename(scratch.parent / 'retained.sqlite')
        index.symlink_to(scratch.parent / 'retained.sqlite')
    elif defect == 'wrong_schema':
        with sqlite3.connect(index) as db:
            db.execute('CREATE TABLE unique_observations (value INTEGER)')
        db.close()
    elif defect == 'unknown_origin':
        value = json.loads(attempt.read_text());value['error'] = 'some unrelated failure'
        attempt.write_text(json.dumps(value))
    else:
        progress = attempt.parent.parent.parent / 'progress.json'
        value = json.loads(progress.read_text());value['runtime_owner']['activity_id'] = 'old-owner'
        progress.write_text(json.dumps(value))
    with pytest.raises(ValueError):
        metadata.plan_failed_metadata_scratch(scratch, attempt)
    assert scratch.exists() and not receipt.exists()


def test_metadata_cleanup_catches_own_open_descriptor_and_changed_plan(failed_metadata_index):
    metadata, scratch, attempt, receipt = failed_metadata_index
    with (scratch / 'index.sqlite').open('rb'):
        with pytest.raises(ValueError, match='process reference'):
            metadata.plan_failed_metadata_scratch(scratch, attempt)
    plan = metadata.plan_failed_metadata_scratch(scratch, attempt)
    (scratch / 'index.sqlite').chmod(0o640)
    with pytest.raises(ValueError):
        metadata.retire_failed_metadata_scratch(plan, receipt)
    assert scratch.is_dir() and not receipt.exists()


def test_metadata_cleanup_retains_quarantine_when_a_reference_appears(failed_metadata_index, monkeypatch):
    from stockagent.data_sync import materialized_cache
    metadata, scratch, attempt, receipt = failed_metadata_index
    plan = metadata.plan_failed_metadata_scratch(scratch, attempt)
    calls = []
    def references(*args, **kwargs):
        calls.append(True)
        return [] if len(calls) == 1 else ['late reference']
    monkeypatch.setattr(materialized_cache, 'process_references_many', references)
    with pytest.raises(ValueError, match='retained'):
        metadata.retire_failed_metadata_scratch(plan, receipt)
    journal = json.loads(receipt.read_text())
    assert journal['state'] == 'quarantine_planned' and journal['allocated_bytes_reclaimed'] == 0
    assert (Path(journal['quarantine']) / 'index.sqlite').exists()


def record(path, **extra):
    return {"path": path, "kind": "file", "size": 7, **extra}


@pytest.fixture
def empty_metadata_index(failed_metadata_index):
    metadata, scratch, attempt, receipt = failed_metadata_index
    index = scratch / 'index.sqlite'
    with sqlite3.connect(index) as db:
        db.execute('DELETE FROM entries')
        db.commit()
        db.execute('VACUUM')
    db.close()
    # Reproduce an interrupted uncommitted spill: valid initial database plus
    # allocated bytes not committed in SQLite's header, with no unique rows.
    with index.open('ab') as stream:
        stream.write(b'abandoned census pages' * 1024)
    return metadata, scratch, attempt, receipt


def test_empty_initial_metadata_index_requires_explicit_proof_and_reclaims_tail(empty_metadata_index):
    metadata, scratch, attempt, receipt = empty_metadata_index
    with pytest.raises(ValueError, match='explicit empty-index proof'):
        metadata.plan_failed_metadata_scratch(scratch)
    attempt.unlink()  # Empty logical state supplies its own exact rebuild proof.
    plan = metadata.plan_failed_metadata_scratch(scratch, empty_index=True)
    assert plan['contract'] == 'empty_metadata_index_retirement_v1'
    assert plan['empty_index_reconstruction']['logical_rows'] == 0
    assert plan['empty_index_reconstruction']['trailing_bytes'] > 0
    assert plan['index']['sha256'] == hashlib.sha256((scratch / 'index.sqlite').read_bytes()).hexdigest()
    result = metadata.retire_failed_metadata_scratch(plan, receipt)
    assert result['state'] == 'retired' and not scratch.exists()
    assert result['allocated_bytes_reclaimed'] == plan['index']['allocated']
    assert result['source_data_files_deleted'] == result['cold_objects_deleted'] == 0


def test_empty_index_mode_never_adopts_a_populated_census(failed_metadata_index):
    metadata, scratch, _attempt, receipt = failed_metadata_index
    with pytest.raises(ValueError, match='empty initial database'):
        metadata.plan_failed_metadata_scratch(scratch, empty_index=True)
    assert scratch.exists() and not receipt.exists()


def test_empty_committed_scope_does_not_read_or_claim_discarded_tail(empty_metadata_index, monkeypatch):
    metadata, scratch, _attempt, receipt = empty_metadata_index
    from stockagent.data_sync import immutable_cache_files
    (scratch/'index.sqlite').chmod(0o644)  # Legacy sqlite default under owned 0700 parent.
    monkeypatch.setattr(immutable_cache_files, 'stable_payload_hash',
        lambda *_a: pytest.fail('a discarded uncommitted tail was reread'))
    plan = metadata.plan_failed_metadata_scratch(scratch, empty_index=True, committed_only=True)
    assert plan['contract'] == 'empty_metadata_index_retirement_v2'
    assert plan['hash_bytes'] == plan['empty_index_reconstruction']['committed_database_bytes']
    assert plan['hash_bytes'] <= 65536 and plan['uncommitted_tail_payload_verified'] is False
    assert metadata.retire_failed_metadata_scratch(plan, receipt)['state'] == 'retired'
    assert not scratch.exists()


@pytest.mark.parametrize('mode', [0o620, 0o660, 0o666])
def test_empty_metadata_still_rejects_group_or_other_writers(empty_metadata_index, mode):
    metadata, scratch, _attempt, _receipt = empty_metadata_index
    (scratch/'index.sqlite').chmod(mode)
    with pytest.raises(ValueError, match='not private'):
        metadata.plan_failed_metadata_scratch(scratch, empty_index=True, committed_only=True)


def test_original_empty_index_cycle_preserves_unknown_and_recent_then_reclaims_exact(empty_metadata_index):
    metadata, scratch, _attempt, receipt = empty_metadata_index
    # The cycle considers disk-backed abandoned tails, not ordinary tiny indexes.
    with (scratch/'index.sqlite').open('ab') as stream:
        stream.write(b'abandoned metadata only'*4096)
    root = scratch.parent
    unknown = root/'stockagent-packed-metadata-ijklmnop'
    unknown.mkdir(mode=0o700); (unknown/'index.sqlite').write_bytes(b'unique non-SQLite data'*8192)
    state = receipt.parent/'maintenance'
    now = max((scratch/'index.sqlite').stat().st_ctime, (unknown/'index.sqlite').stat().st_ctime)
    result = metadata.maintain_empty_metadata_scratch(root, state, apply=True, now=now)
    assert result['candidate_count'] == 0 and scratch.exists() and unknown.exists()
    result = metadata.maintain_empty_metadata_scratch(root, state, now=now+7200)
    assert scratch.exists() and any(row['state']=='eligible' for row in result['results'])
    result = metadata.maintain_empty_metadata_scratch(root, state, apply=True, now=now+7200)
    assert not scratch.exists() and unknown.exists() and result['allocated_bytes_reclaimed'] > 0
    assert result['source_data_files_deleted'] == result['cold_objects_deleted'] == 0
    assert any(row['state']=='retained' for row in result['results'])


def test_empty_index_cycle_never_unlinks_a_live_empty_database(empty_metadata_index):
    metadata, scratch, _attempt, receipt = empty_metadata_index
    with (scratch/'index.sqlite').open('ab') as handle:
        handle.write(b'empty trailing pages'*8192)
    with (scratch/'index.sqlite').open('rb'):
        result = metadata.maintain_empty_metadata_scratch(scratch.parent, receipt.parent/'maintenance',
            apply=True, now=(scratch/'index.sqlite').stat().st_ctime+7200)
    assert scratch.exists() and result['allocated_bytes_reclaimed'] == 0
    assert 'process reference' in result['results'][0]['reason']


@pytest.mark.parametrize('defect', ['other-table', 'application-id', 'user-version', 'freelist', 'corrupt', 'shared', 'extra-member'])
def test_empty_index_proof_rejects_other_state_and_unknown_bytes(empty_metadata_index, defect):
    metadata, scratch, _attempt, receipt = empty_metadata_index
    index = scratch / 'index.sqlite'
    if defect in ('other-table', 'application-id', 'user-version', 'freelist'):
        with sqlite3.connect(index) as db:
            if defect == 'other-table':
                db.execute('CREATE TABLE original_observations(value BLOB)')
            elif defect == 'application-id':
                db.execute('PRAGMA application_id=42')
            elif defect == 'user-version':
                db.execute('PRAGMA user_version=7')
            else:
                db.execute('INSERT INTO entries VALUES (?,?,?,?,?,?)', (b'large', 'file', 0, None, None, 'x' * 100000))
                db.commit()
                db.execute('DELETE FROM entries')
        db.close()
    elif defect == 'corrupt':
        with index.open('r+b') as stream:
            stream.write(b'not an intact SQLite database')
    elif defect == 'shared':
        os.link(index, scratch.parent / 'another-owner.sqlite')
    else:
        (scratch / 'unknown.bin').write_bytes(b'retain')
    with pytest.raises((ValueError, sqlite3.DatabaseError)):
        metadata.plan_failed_metadata_scratch(scratch, empty_index=True)
    assert scratch.exists() and not receipt.exists()


@pytest.mark.parametrize('mutation', ['committed-row', 'changed-tail'])
def test_empty_index_apply_revalidates_logical_state_and_entire_trailing_bytes(empty_metadata_index, mutation):
    metadata, scratch, _attempt, receipt = empty_metadata_index
    plan = metadata.plan_failed_metadata_scratch(scratch, empty_index=True)
    index = scratch / 'index.sqlite'
    if mutation == 'committed-row':
        with sqlite3.connect(index) as db:
            db.execute('INSERT INTO entries VALUES (?,?,?,?,?,?)',
                       (b'unique', 'file', 7, None, None, json.dumps(record('unique'))))
        db.close()
    else:
        with index.open('r+b') as stream:
            stream.seek(-1, os.SEEK_END)
            stream.write(b'!')
    with pytest.raises(ValueError):
        metadata.retire_failed_metadata_scratch(plan, receipt)
    assert scratch.exists() and not receipt.exists()


def test_empty_index_gate_includes_its_own_open_descriptor(empty_metadata_index):
    metadata, scratch, _attempt, _receipt = empty_metadata_index
    with (scratch / 'index.sqlite').open('rb'):
        with pytest.raises(ValueError, match='process reference'):
            metadata.plan_failed_metadata_scratch(scratch, empty_index=True)


def test_metadata_retirement_cli_requires_one_explicit_origin(tmp_path):
    from scripts.packed_snapshot import build_parser
    parser = build_parser()
    command = ['metadata-scratch-plan', str(tmp_path / 'index'), '--output', str(tmp_path / 'plan.json')]
    with pytest.raises(SystemExit):
        parser.parse_args(command)
    with pytest.raises(SystemExit):
        parser.parse_args(command + ['--empty-index', '--failed-attempt', str(tmp_path / 'old.json')])
    args = parser.parse_args(command + ['--empty-index'])
    assert args.empty_index and args.failed_attempt is None


@pytest.mark.parametrize('limit', [1, 100])
def test_census_order_survives_spill_and_releases_early_closed_cursor(limit):
    with MetadataRows(dict, dict, memory_rows=limit) as rows:
        rows.extend([record('z', census_order=0), record('a', census_order=2),
                     record('m', census_order=1)])
        rows.sort(key=lambda row: row['path'])
        assert [row['path'] for row in rows.in_census_order()] == ['z', 'm', 'a']
        assert not rows._cursors
        iterator = rows.in_census_order()
        assert next(iterator)['path'] == 'z'
        assert bool(rows._cursors) is rows.spilled
        iterator.close()
        assert not rows._cursors


@pytest.mark.parametrize('limit', [1, 100])
def test_object_paths_preserve_order_updates_unicode_and_cursor_lifecycle(limit):
    with MetadataRows(dict, dict, memory_rows=limit) as rows:
        paths = ['雪', 'a', 'é', 'surrogate\udcff', 'zero']
        rows.extend(record(path, storage={'kind': 'pack', 'object_sha256': 'one'}) for path in paths)
        rows.sort(key=lambda row: row['path'])
        assert list(rows.object_paths('one')) == sorted(paths)
        assert list(rows.object_paths('missing')) == []
        row = next(iter(rows.object_rows('one')))
        row['storage']['object_sha256'] = 'two'
        rows.update(row)
        assert list(rows.object_paths('two')) == ['a']
        assert list(rows.object_paths('one')) == sorted(set(paths) - {'a'})
        iterator = rows.object_paths('one')
        assert next(iterator) == 'surrogate\udcff'
        assert bool(rows._cursors) is rows.spilled
        iterator.close()
        assert not rows._cursors


def test_spilled_object_paths_use_covering_index_without_decoding_payload(monkeypatch):
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend(record(path, payload='large original metadata' * 1024,
                           storage={'kind': 'pack', 'object_sha256': 'one'}) for path in ['b', 'a'])
        def reject_decode(_):
            raise AssertionError('names-only lookup must not decode a data payload')
        monkeypatch.setattr(rows, '_decode', reject_decode)
        assert list(rows.object_paths('one')) == ['a', 'b']
        plan = rows._db.execute('EXPLAIN QUERY PLAN SELECT path FROM entries WHERE object_sha=? ORDER BY path',
                                ('one',)).fetchall()
        assert any('COVERING INDEX object_entries' in row[-1] for row in plan)
        assert not rows._cursors


def test_object_path_cursor_can_be_closed_by_metadata_owner():
    rows = MetadataRows(dict, dict, memory_rows=1)
    rows.extend(record(path, storage={'kind': 'pack', 'object_sha256': 'one'}) for path in ['a', 'b'])
    iterator = rows.object_paths('one')
    assert next(iterator) == 'a'
    rows.close()
    iterator.close()
    assert not rows._cursors and rows._db is None


@pytest.mark.parametrize("limit", [1, 100])
def test_index_preserves_sorted_rows_mutations_groups_and_hints(limit, isolated_scratch):
    with MetadataRows(dict, dict, memory_rows=limit) as rows:
        rows.extend([record("雪"), record("a"), record("é"), record("zero", size=0)])
        rows.sort(key=lambda row: row["path"])
        assert rows.spilled is (limit == 1)
        assert [row["path"] for row in rows] == ["a", "zero", "é", "雪"]
        for index, row in enumerate(rows):
            row["storage"] = {"kind": "pack", "object_sha256": str(index % 2)}
            rows.update(row, changed_bucket=index % 2)
        assert rows.changed_groups() == [(0, 2, 14), (1, 2, 7)]
        assert [row["path"] for row in rows.changed(1)] == ["zero", "雪"]
        assert [row["path"] for row in rows.object_rows("0")] == ["a", "é"]
        assert rows.take_file_hint("zero")["size"] == 0
        assert rows.take_file_hint("missing") is None
        scratch = Path(rows._scratch.name) if rows.spilled else None
        if scratch:
            assert scratch.parent == isolated_scratch and scratch.stat().st_mode & 0o777 == 0o700
    if scratch:
        assert not scratch.exists()


@pytest.mark.parametrize('limit',[1,32768])
def test_buffered_publication_keeps_order_and_every_updated_member(limit):
    values=[record(f'root/{n:05d}',size=n) for n in range(900)]
    values.extend(record(path) for path in ('root/é','root/雪','root/\udcff'))
    with MetadataRows(dict,dict,memory_rows=limit) as rows:
        rows.extend(values);rows.sort(key=lambda row:row['path'])
        paths=[]
        for row in rows.in_publication_order():
            paths.append(row['path']);row['sha256']='a'*64
            row['storage']={'kind':'pack','object_sha256':'b'*64}
            rows.update(row,changed_bucket=0)
        assert paths==sorted(row['path'] for row in values)
        assert len(paths)==len(set(paths))==len(values)
        assert all(row.get('sha256')=='a'*64 and row['storage']['object_sha256']=='b'*64 for row in rows)
        assert not rows._cursors


@pytest.mark.parametrize('limit',[1,32768])
def test_ordered_hints_match_indexed_lookup_and_close_early(limit):
    values=[record(path) for path in ('a','c','é','雪','\udcff')]
    values.insert(1,{'path':'b','kind':'directory','mode':0o755})
    with MetadataRows(dict,dict,memory_rows=limit) as rows:
        rows.extend(values);rows.sort(key=lambda row:row['path'])
        paths=['0','a','b','c','d','é','雪','\udcff','\uffff']
        expected=[rows.take_file_hint(path) for path in paths] if rows.spilled else [
            next((r for r in values if r['path']==path and r['kind']=='file'),None) for path in paths]
        with rows.ordered_file_hints() as lookup:
            assert [lookup(path) for path in paths]==expected
        assert not rows._cursors
        with rows.ordered_file_hints() as lookup:
            lookup('a')
            with pytest.raises(ValueError,match='strictly increasing'):lookup('a')
        assert not rows._cursors


def test_publisher_dense_spilled_route_and_full_readback(tmp_path,monkeypatch):
    source=tmp_path/'source';source.mkdir()
    for n in range(280):(source/f'{n:04d}.bin').write_bytes(f'original-{n}'.encode())
    cold=tmp_path/'cold'
    original=packed.MetadataRows
    class SpilledMetadataRows(original):
        def __init__(self,*args,**kwargs):
            super().__init__(*args,**{**kwargs,'memory_rows':1})
    monkeypatch.setattr(packed,'MetadataRows',SpilledMetadataRows)
    first=packed.publish_packed_snapshot(cold,'routing-parity',source,node_id='test')
    (source/'0000.bin').write_bytes(b'new source value')
    (source/'0001.bin').unlink()
    (source/'new.bin').write_bytes(b'new member')
    second=packed.publish_packed_snapshot(cold,'routing-parity',source,node_id='test')
    assert second.manifest_sha256!=first.manifest_sha256
    assert packed.verify_packed_snapshot(cold,second,reconstruct_all=True)['independently_reconstructed_files']==280
    restored=packed.fetch_packed_snapshot(cold,tmp_path/'restored',second)
    assert {p.name:p.read_bytes() for p in restored.iterdir() if p.is_file()}=={
        p.name:p.read_bytes() for p in source.iterdir()}
    packed.verify_packed_snapshot(cold,first,reconstruct_all=True)


@pytest.mark.parametrize('limit', [1, 100])
def test_routed_group_bulk_update_preserves_buckets_sizes_objects_and_order(limit):
    with MetadataRows(dict, dict, memory_rows=limit) as rows:
        rows.extend(record(path) for path in ['雪', 'a', 'é', 'surrogate\udcff'])
        rows.sort(key=lambda row: row['path'])
        for index, row in enumerate(rows):
            rows.update(row, changed_bucket=index % 2)
        assert rows.changed_groups() == [(0, 2, 14), (1, 2, 14)]
        # Build both indexes and exercise an open changed-group cursor while
        # the already consumed members receive their new storage mappings.
        assert list(rows.object_paths('new')) == []
        iterator = rows.changed(0)
        first = next(iterator)
        first['size'] = 11  # A captured mutable control can change size.
        first['storage'] = {'kind': 'pack', 'object_sha256': 'new'}
        rows.update_many(iter([first]))
        remaining = list(iterator)
        assert len(remaining) == 1 and remaining[0]['path'] != first['path']
        remaining[0]['storage'] = {'kind': 'pack', 'object_sha256': 'new'}
        rows.update_many(remaining)
        assert rows.changed_groups() == [(0, 2, 18), (1, 2, 14)]
        assert list(rows.object_paths('new')) == sorted([first['path'], remaining[0]['path']])
        assert not rows._cursors
        rows.update_many(iter(()))


def test_spilled_bulk_updates_reject_missing_census_members():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend([record('a'), record('b')])
        with pytest.raises(ValueError, match='every census member'):
            rows.update_many(iter([record('a'), record('unknown')]))
        assert len(rows) == 2  # Never insert a missing source to hide failure.


def test_incremental_routing_groups_only_current_changes_and_reuses_legacy_index():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend(record(f'p{i:03d}') for i in range(250))
        by_name = {row['path']: row for row in rows}
        rows.update(by_name['p240'], changed_bucket=9)  # A prior routed census.
        rows.clear_changed_groups()
        rows.begin_incremental_routing()
        rows.update(by_name['p240'], changed_bucket=1)
        rows.update(by_name['p240'], changed_bucket=-1)
        rows.update(by_name['p004'], changed_bucket=-1)
        rows.update(by_name['p008'], changed_bucket=2)
        by_name['p240']['size'] = 99
        rows.update_many([by_name['p240']])
        trace = []
        rows._db.set_trace_callback(trace.append)
        assert rows.changed_groups() == [(-1, 2, 106), (2, 1, 7)]
        assert [item['path'] for item in rows.changed(-1)] == ['p004', 'p240']
        groups_sql = next(sql for sql in trace if 'GROUP BY' in sql)
        plan = [entry[3] for entry in rows._db.execute('EXPLAIN QUERY PLAN ' + groups_sql)]
        assert plan == ['SCAN publication_changes']
        rows.clear_changed_groups()
        assert rows.changed_groups() == [] and list(rows.changed(-1)) == []

    with MetadataRows(dict, dict, memory_rows=1) as legacy:
        legacy.extend([record('a'), record('b')])
        legacy._db.execute('CREATE INDEX changed_entries ON entries(bucket,path) WHERE bucket IS NOT NULL')
        legacy.begin_incremental_routing()
        legacy.update(next(iter(legacy)), changed_bucket=0)
        assert legacy.changed_groups() == [(0, 1, 7)]
        assert not legacy._tracking_changes


def test_dense_incremental_routing_falls_back_under_an_open_source_cursor():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend(record(f'row-{i:04d}') for i in range(400))
        rows.begin_incremental_routing()
        for item in rows.in_publication_order():
            rows.update(item, changed_bucket=1)
        assert not rows._tracking_changes
        assert rows.changed_groups() == [(1, 400, 2800)]
        assert [item['path'] for item in rows.changed(1)] == [f'row-{i:04d}' for i in range(400)]


def test_storage_only_sql_does_not_rewrite_the_routing_index():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend([record('a'), record('b')])
        for row in rows:
            rows.update(row, changed_bucket=0)
        rows.changed_groups()
        trace = []
        rows._db.set_trace_callback(trace.append)
        rows.update_many(rows.changed(0))
        rows.update(next(iter(rows)))
        updates = [sql for sql in trace if sql.startswith('UPDATE')]
        assert len(updates) == 3 and all('bucket=' not in sql for sql in updates)
        candidate = 'UPDATE entries SET kind=?,size=?,object_sha=?,data=? WHERE path=?'
        reference = ('UPDATE entries SET kind=?,size=?,object_sha=?,'
                     'bucket=COALESCE(?,bucket),data=? WHERE path=?')
        parameters = ('file', 7, None, '{}', b'a')
        operations = lambda sql, values: [row[1] for row in rows._db.execute('EXPLAIN ' + sql, values)]
        assert 'IdxDelete' not in operations(candidate, parameters)
        assert 'IdxDelete' in operations(reference, (*parameters[:3], None, *parameters[3:]))


def test_spill_failure_cleans_only_its_disposable_metadata(monkeypatch):
    with pytest.raises(RuntimeError, match="original failure"):
        with MetadataRows(dict, dict, memory_rows=1) as rows:
            rows.extend([record("a"), record("b")])
            scratch = Path(rows._scratch.name)
            raise RuntimeError("original failure")
    assert not scratch.exists()


@pytest.mark.parametrize("limit", [1, 3, 100])
def test_streamed_donor_upsert_is_last_wins_and_keeps_unique_sorted_hints(limit):
    with MetadataRows(dict, dict, memory_rows=limit) as rows:
        for path in ("雪", "a", "é"):
            rows.upsert(record(path, storage={"kind": "pack", "object_sha256": "old"}))
        rows.sort(key=lambda row: row["path"])
        assert len(list(rows.object_rows("old"))) == 3
        rows.upsert(record("a", size=42, storage={"kind": "pack", "object_sha256": "new"}))
        rows.upsert(record("zero", size=0))  # Also exercises spill exactly after a replacement.
        rows.upsert(record("雪", size=99))
        rows.sort(key=lambda row: row["path"])
        assert len(rows) == 4
        assert [row["path"] for row in rows] == ["a", "zero", "é", "雪"]
        assert [row["path"] for row in rows.object_rows("old")] == ["é"]
        assert rows.take_file_hint("a")["size"] == 42
        assert rows.take_file_hint("雪")["size"] == 99


def test_sqlite_index_uses_bounded_page_cache_not_mmap_or_memory_temp():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend([record("a"), record("b")])
        assert rows._db.execute("PRAGMA cache_size").fetchone() == (-8192,)
        assert rows._db.execute("PRAGMA temp_store").fetchone() == (1,)
        with pytest.raises(sqlite3.IntegrityError):
            rows.append(record("a"))


def test_interrupted_iterator_can_close_after_index_without_unraisable_errors():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend([record("a"), record("b")])
        iterator = iter(rows)
        assert next(iterator)["path"] == "a"
    iterator.close()


def test_bulk_insert_duplicate_keeps_exact_successful_prefix_and_count():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        with pytest.raises(sqlite3.IntegrityError):
            rows.extend(record(name) for name in ('a', 'b', 'c', 'b', 'unseen'))
        assert len(rows) == 3
        assert [row['path'] for row in rows] == ['a', 'b', 'c']
        rows.append(record('d'))
        assert len(rows) == 4


def test_bulk_insert_generator_failure_preserves_incremental_visibility():
    with MetadataRows(dict, dict, memory_rows=1) as rows:
        rows.extend([record('a'), record('b')])
        def values():
            for name, count in [('c', 2), ('d', 3), ('e', 4)]:
                assert len(rows) == count
                yield record(name)
            assert len(rows) == 5
            raise ValueError('interrupted inventory')
        with pytest.raises(ValueError, match='interrupted inventory'):
            rows.extend(values())
        assert len(rows) == 5
        assert [row['path'] for row in rows] == list('abcde')


def test_memory_pressure_spills_admitted_index_without_losing_any_rows():
    decisions = iter([True, False])
    with MetadataRows(dict, dict, memory_rows=20000, memory_guard=lambda: next(decisions)) as rows:
        rows.extend(record(f'{number:05}') for number in range(8200))
        assert rows.spilled and len(rows) == 8200
        assert [row['path'] for row in rows] == [f'{number:05}' for number in range(8200)]


@pytest.mark.parametrize('limit', [1, 20000])
@pytest.mark.parametrize('count', [0, 8191, 8192, 8193])
def test_fused_inventory_validates_all_rows_before_exposing_the_index(monkeypatch, limit, count):
    manifest = {'schema_version': 1,
                'source': {'files': 0, 'directories': count, 'symlinks': 0, 'logical_bytes': 0},
                'archive': {'objects': []}}
    def values(*_):
        for number in range(count):
            yield {'path': f'directory-{number:06}', 'kind': 'directory', 'mode': 0o755}
    monkeypatch.setattr(packed, '_iter_inventory', values)
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', limit)
    original = packed._validate_inventory
    checked = []
    def validate(manifest, entries, **kwargs):
        # The original validator sees the input stream, not a second decode
        # of a completed temporary SQLite index.
        assert not isinstance(entries, MetadataRows)
        result = original(manifest, entries, **kwargs)
        checked.append(result['counts'])
        return result
    monkeypatch.setattr(packed, '_validate_inventory', validate)
    with packed._open_inventory(Path('/unused'), manifest, validate=True) as rows:
        assert checked == [manifest['source']]
        assert len(rows) == count
        assert list(rows) == list(values())
        assert rows.spilled is (count > limit)


@pytest.mark.parametrize('failure', ['row_mode', 'aggregate_count', 'source_read'])
def test_fused_inventory_rejects_invalid_stream_and_releases_scratch(monkeypatch, isolated_scratch, failure):
    manifest = {'schema_version': 1,
                'source': {'files': 0, 'directories': 8194, 'symlinks': 0, 'logical_bytes': 0},
                'archive': {'objects': []}}
    def values(*_):
        for number in range(8193):
            yield {'path': f'directory-{number:06}', 'kind': 'directory',
                   'mode': 0o10000 if failure == 'row_mode' and number == 8192 else 0o755}
        if failure == 'source_read':
            raise SnapshotError('source changed while reading')
    monkeypatch.setattr(packed, '_iter_inventory', values)
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    with pytest.raises(SnapshotError):
        with packed._open_inventory(Path('/unused'), manifest, validate=True):
            pytest.fail('a rejected inventory must never be exposed')
    assert not list(isolated_scratch.iterdir())


def test_fused_inventory_retains_encoded_checksum_and_original_rows(tmp_path, monkeypatch):
    original = source(tmp_path / 'source')
    cold = tmp_path / 'cold'
    release = packed.publish_packed_snapshot(cold, 'test', original, node_id='test', pack_buckets=1)
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    expected = packed._load_inventory(cold, release.manifest)
    with packed._open_inventory(cold, release.manifest, validate=True) as rows:
        assert list(rows) == expected
    descriptor = release.manifest['archive']['inventory']
    inventory = cold / descriptor['relpath']
    inventory.write_bytes(b'x' * descriptor['bytes'])
    with pytest.raises(SnapshotError, match='checksum mismatch'):
        with packed._open_inventory(cold, release.manifest, validate=True):
            pytest.fail('a changed inventory must never be exposed')


def test_adaptive_inventory_has_identical_full_recovery_and_visible_loading_progress(tmp_path, monkeypatch):
    from stockagent import remote_build
    original = source(tmp_path / 'source')
    cold = tmp_path / 'cold'
    release = packed.publish_packed_snapshot(cold, 'test', original, node_id='test', pack_buckets=1)
    monkeypatch.setattr(packed, 'METADATA_MEMORY_ROWS', 1)
    monkeypatch.setattr(remote_build, 'observe_node', lambda *_: {'limits': {'memory_headroom_bytes': 1024**4}})
    events = []
    with packed._open_inventory(cold, release.manifest, adaptive_memory=True, progress=events.append) as rows:
        assert not rows.spilled
        assert events[0]['stage'] == 'load-packed-inventory'
        assert events[0]['completed_items'] == 0
        assert events[-1]['completed_items'] == len(rows) == events[-1]['total_items']
        assert all(event['acceptance'] is False for event in events)
    memory = packed.verify_packed_snapshot(cold, release, reconstruct_all=True,
                                          adaptive_inventory_memory=True, progress=events.append)
    monkeypatch.setattr(remote_build, 'observe_node', lambda *_: {'limits': {'memory_headroom_bytes': 0}})
    with packed._open_inventory(cold, release.manifest, adaptive_memory=True) as rows:
        assert rows.spilled
    spilled = packed.verify_packed_snapshot(cold, release, reconstruct_all=True,
                                           adaptive_inventory_memory=True)
    assert memory == spilled
    assert memory['independently_reconstructed_files'] == 15
    assert any(event['stage'] == 'validate-packed-inventory' for event in events)


def test_bootstrap_benchmark_uses_the_real_reader_with_equal_metadata_and_no_public_write():
    from scripts.benchmark_packed_metadata import bootstrap_trial
    retained = bootstrap_trial(20, 'retained', 2)
    bounded = bootstrap_trial(20, 'bounded', 2)
    assert retained['inventory_sha256'] == bounded['inventory_sha256']
    assert retained['metadata_rows'] == bounded['metadata_rows'] == 20
    assert retained['spilled'] is False and bounded['spilled'] is True
    assert retained['public_heads_modified'] == bounded['public_heads_modified'] == 0


def source(root):
    root.mkdir()
    (root / "empty-directory").mkdir()
    for number in range(13):
        (root / f"{number:03}.json").write_text(json.dumps(
            {"code": "0050", "value": -number, "missing": None, "volume_unit": "shares"}))
    (root / "empty.bin").write_bytes(b"")
    (root / "large.bin").write_bytes(b"a" * 48 + b"b" * 48)
    (root / "link").symlink_to("000.json")
    return root


@pytest.mark.parametrize("chunked", [False, True])
def test_spilled_complete_pipeline_matches_ram_and_preserves_all_versions(tmp_path, monkeypatch, chunked):
    original = source(tmp_path / "source")
    opts = {"node_id": "test", "loose_file_threshold_bytes": 80, "pack_buckets": 2}
    if chunked:
        opts["file_chunk_bytes"] = 32
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 1000)
    ram = packed.publish_packed_snapshot(tmp_path / "ram", "test", original, **opts)
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 2)
    disk = packed.publish_packed_snapshot(tmp_path / "disk", "test", original, **opts)
    assert ram.manifest["archive"]["inventory"] == disk.manifest["archive"]["inventory"]
    assert ram.manifest["archive"]["objects"] == disk.manifest["archive"]["objects"]

    # The canonical all-file verifier must never request a full Python list.
    def forbid_load(*_):
        pytest.fail("all-file verification must stream its one inventory")
    with monkeypatch.context() as streaming_check:
        streaming_check.setattr(packed, "_load_inventory", forbid_load)
        for cold, release in ((tmp_path / "ram", ram), (tmp_path / "disk", disk)):
            proof = packed.verify_packed_snapshot(cold, release, reconstruct_all=True)
            assert proof["independently_reconstructed_files"] == 15
            assert proof["independently_reconstructed_bytes"] == release.manifest["source"]["logical_bytes"]
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 2)
    before = disk.manifest_sha256
    noop = packed.publish_packed_snapshot(tmp_path / "disk", "test", original, **opts)
    assert noop.manifest_sha256 == before
    (original / "001.json").write_bytes(b"historical revision")
    (original / "002.json").unlink()
    (original / "new.json").write_bytes(b"new observation")
    (original / "large.bin").write_bytes(b"a" * 48 + b"b" * 48 + b"new")
    update = packed.publish_packed_snapshot(tmp_path / "disk", "test", original, **opts)
    assert update.manifest["archive"]["reused_files"] == 12
    for release in (disk, update):
        proof = packed.verify_packed_snapshot(tmp_path / "disk", release, reconstruct_all=True)
        assert proof["independently_reconstructed_files"] == 15
        restored = packed.fetch_packed_snapshot(tmp_path / "disk", tmp_path / "restored", release)
        if release == disk:
            assert (restored / "002.json").is_file()
            assert json.loads((restored / "001.json").read_text())["value"] == -1
        else:
            assert not (restored / "002.json").exists()
            assert (restored / "001.json").read_bytes() == b"historical revision"


def test_pack_splitting_bounds_central_directory_without_losing_noop_reuse(tmp_path, monkeypatch):
    original = source(tmp_path / "source")
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 2)
    monkeypatch.setattr(packed, "MAX_PACK_MEMBERS", 3)
    release = packed.publish_packed_snapshot(tmp_path / "cold", "test", original,
                                           node_id="test", pack_buckets=1)
    objects = release.manifest["archive"]["objects"]
    assert len(objects) == 5 and all(item["file_count"] <= 3 for item in objects)
    proof = packed.verify_packed_snapshot(tmp_path / "cold", release, reconstruct_all=True)
    assert proof["independently_reconstructed_files"] == 15
    noop = packed.publish_packed_snapshot(tmp_path / "cold", "test", original, node_id="test", pack_buckets=1)
    assert noop.manifest_sha256 == release.manifest_sha256


def test_all_file_verifier_fuses_crc_and_sha_but_rejects_wrong_original_hash(tmp_path, monkeypatch):
    original = source(tmp_path / "source")
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 2)
    cold = tmp_path / "cold"
    release = packed.publish_packed_snapshot(cold, "test", original, node_id="test", pack_buckets=1)
    monkeypatch.setattr(zipfile.ZipFile, "testzip", lambda *_: pytest.fail("do not decompress every member twice"))
    assert packed.verify_packed_snapshot(cold, release, reconstruct_all=True)["independently_reconstructed_files"] == 15
    iterate = packed._iter_inventory
    def wrong_hash(*args):
        for row in iterate(*args):
            if row["path"] == "001.json":
                row["sha256"] = "0" * 64
            yield row
    monkeypatch.setattr(packed, "_iter_inventory", wrong_hash)
    with pytest.raises(SnapshotError, match="exact cold reconstruction failed"):
        packed.verify_packed_snapshot(cold, release, reconstruct_all=True)


def test_all_file_and_explicit_path_modes_are_not_ambiguous(tmp_path):
    original = source(tmp_path / "source")
    release = packed.publish_packed_snapshot(tmp_path / "cold", "test", original, node_id="test")
    with pytest.raises(SnapshotError, match="choose either"):
        packed.verify_packed_snapshot(tmp_path / "cold", release, reconstruct_all=True, reconstruct_paths=[])


def test_first_small_files_hash_only_while_packing_and_report_real_progress(tmp_path, monkeypatch):
    original = tmp_path / "source"
    original.mkdir()
    for number in range(4):
        (original / f"{number}.json").write_bytes(bytes([number]) * number)
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 2)
    def redundant_read(*args, **kwargs):
        pytest.fail("new small files must not be read before their one-pass pack")
    monkeypatch.setattr(packed, "_hash_source_entry", redundant_read)
    progress = []
    cold = tmp_path / "cold"
    release = packed.publish_packed_snapshot(cold, "test", original, node_id="test", progress=progress.append)
    routed = [row for row in progress if row["stage"] == "routing_and_hashing"][-1]
    assert routed["files_routed"] == 4 and routed["files_hashed"] == 0
    assert progress[-1]["files_hashed"] == 4
    assert progress[-1]["logical_bytes_processed"] == 6
    assert packed.verify_packed_snapshot(cold, release, reconstruct_all=True)["independently_reconstructed_files"] == 4


@pytest.mark.parametrize("capacity", [1, 17, 4096])
def test_seekable_pack_buffer_matches_binary_seek_and_write(capacity):
    expected, actual = io.BytesIO(), io.BytesIO()
    buffer = packed._SeekablePackBuffer(actual, capacity=capacity)
    rng = random.Random(1891)
    for _ in range(250):
        payload = rng.randbytes(rng.randrange(0, 100))
        assert buffer.write(payload) == expected.write(payload)
        assert len(buffer._buffer) <= capacity
        target = rng.randrange(0, len(expected.getvalue()) + 20)
        assert buffer.seek(target) == expected.seek(target)
        delta = -rng.randrange(0, target + 1)
        assert buffer.seek(delta, os.SEEK_CUR) == expected.seek(delta, os.SEEK_CUR)
    buffer.flush()
    assert actual.getvalue() == expected.getvalue()
    assert buffer.tell() == expected.tell()
    with pytest.raises(ValueError, match="negative"):
        buffer.seek(-1)
    with pytest.raises(io.UnsupportedOperation):
        buffer.seek(0, os.SEEK_END)


def test_pack_buffer_coalesces_backpatches_and_remains_bounded():
    class Measured(io.BytesIO):
        writes = 0
        def write(self, block):
            self.writes += 1
            return super().write(block)
    output = Measured()
    buffer = packed._SeekablePackBuffer(output, capacity=4096)
    for index in range(2048):
        position = buffer.tell()
        buffer.write(b"x" * 64)
        buffer.seek(position)
        buffer.write(index.to_bytes(8, "big"))
        buffer.seek(position + 64)
        assert len(buffer._buffer) <= 4096
    buffer.flush()
    assert output.writes == 32  # Not two writes/backward seeks per member.
    assert len(output.getvalue()) == 2048 * 64


@pytest.mark.parametrize("capacity", [1, 137, 131072])
def test_pack_buffer_retains_exact_legacy_zip_bytes_and_member_crc(tmp_path, monkeypatch, capacity):
    original = source(tmp_path / "source")
    (original / "大檔.parquet").write_bytes(random.Random(42).randbytes(150000))
    entries, _ = packed._collect_entries(original)
    entries = [entry for entry in entries if entry.kind == "file"]
    legacy, candidate = tmp_path / "legacy.zip", tmp_path / "candidate.zip"
    # The previous implementation used ZipFile's ordinary seekable file.
    with zipfile.ZipFile(legacy, "x", compression=zipfile.ZIP_DEFLATED,
                         compresslevel=packed.DEFAULT_COMPRESSION_LEVEL, allowZip64=True) as archive:
        for entry in entries:
            with archive.open(packed._zip_info(entry), "w", force_zip64=True) as target:
                target.write((original / entry.path).read_bytes())
    native = packed._SeekablePackBuffer
    monkeypatch.setattr(packed, "_SeekablePackBuffer", lambda stream: native(stream, capacity=capacity))
    packed._write_pack(original, entries, candidate, compression_level=packed.DEFAULT_COMPRESSION_LEVEL)
    assert candidate.read_bytes() == legacy.read_bytes()
    with zipfile.ZipFile(candidate) as archive:
        assert archive.testzip() is None
        for entry in entries:
            raw = (original / entry.path).read_bytes()
            assert archive.read(entry.path) == raw
            assert entry.sha256 == hashlib.sha256(raw).hexdigest()


@pytest.mark.parametrize('operation', ['pack', 'hash'])
def test_descriptor_source_read_uses_one_path_stat_and_preserves_full_hash(tmp_path, monkeypatch, operation):
    root = tmp_path / 'source'
    root.mkdir()
    path = root / '原值.json'
    raw = b'{"value":-7,"missing":null,"unit":"shares"}'
    path.write_bytes(raw)
    entries, _ = packed._collect_entries(root)
    entry = next(row for row in entries if row.kind == 'file')
    observed, original = [], Path.lstat
    def counted(member, *args, **kwargs):
        if member == path:
            observed.append(member)
        return original(member, *args, **kwargs)
    monkeypatch.setattr(Path, 'lstat', counted)
    if operation == 'hash':
        assert packed._hash_source_entry(root, entry) == hashlib.sha256(raw).hexdigest()
    else:
        output = tmp_path / 'packed.zip'
        packed._write_pack(root, [entry], output, compression_level=6)
        with zipfile.ZipFile(output) as archive:
            assert archive.read(entry.path) == raw and archive.testzip() is None
        assert entry.sha256 == hashlib.sha256(raw).hexdigest()
    assert observed == [path]


@pytest.mark.parametrize('fault', ['missing', 'symlink', 'fifo', 'directory', 'changed'])
def test_descriptor_source_read_rejects_post_census_substitution_without_hanging(tmp_path, fault):
    root = tmp_path / 'source'
    root.mkdir()
    path = root / 'original'
    path.write_bytes(b'original')
    entries, _ = packed._collect_entries(root)
    entry = next(row for row in entries if row.kind == 'file')
    path.unlink()
    if fault == 'symlink':
        outside = tmp_path / 'outside'
        outside.write_bytes(b'original')
        path.symlink_to(outside)
    elif fault == 'fifo':
        os.mkfifo(path)
    elif fault == 'directory':
        path.mkdir()
    elif fault == 'changed':
        path.write_bytes(b'changed')
    with pytest.raises(packed.SnapshotError, match='source (entry|file)'):
        with packed._open_source_entry(root, entry):
            pytest.fail('substituted source must not be yielded')


@pytest.mark.parametrize('fault', ['in_place', 'atomic_replace'])
def test_descriptor_source_read_rejects_mutation_after_open(tmp_path, fault):
    root = tmp_path / 'source'
    root.mkdir()
    path = root / 'original'
    path.write_bytes(b'original')
    entries, _ = packed._collect_entries(root)
    entry = next(row for row in entries if row.kind == 'file')
    with pytest.raises(packed.SnapshotError, match='source file changed'):
        with packed._open_source_entry(root, entry) as stream:
            assert stream.read() == b'original'
            if fault == 'in_place':
                path.write_bytes(b'changed!')
            else:
                replacement = root / 'temporary'
                replacement.write_bytes(b'original')
                replacement.replace(path)


@pytest.mark.parametrize("result", [0, None, "error"])
def test_pack_buffer_propagates_failed_output(result):
    class Failed(io.BytesIO):
        def write(self, block):
            if result == "error":
                raise OSError("deliberate storage error")
            return result
    buffer = packed._SeekablePackBuffer(Failed(), capacity=4)
    with pytest.raises(OSError):
        buffer.write(b"too many bytes")


@pytest.mark.parametrize("maximum_write", [1, 7])
def test_pack_buffer_drains_positive_partial_writes_without_losing_backpatches(maximum_write):
    class PartialOutput(io.BytesIO):
        def write(self, block):
            return super().write(block[:maximum_write])
    output, expected = PartialOutput(), io.BytesIO()
    buffer = packed._SeekablePackBuffer(output, capacity=17)
    for stream in (buffer, expected):
        stream.write(b'original stored member' * 4)
        stream.seek(4)
        stream.write(b'patched ZIP header')
        stream.seek(100)
        stream.write(b'final member')
    buffer.flush()
    assert output.getvalue() == expected.getvalue()
    assert buffer.tell() == expected.tell()


def test_pack_buffer_failure_does_not_advance_an_accepted_head(tmp_path, monkeypatch):
    original = source(tmp_path / "source")
    cold = tmp_path / "cold"
    accepted = packed.publish_packed_snapshot(cold, "test", original, node_id="test")
    (original / "new.json").write_bytes(b"new observation")
    def failed_flush(_self):
        raise OSError("deliberate buffered storage failure")
    monkeypatch.setattr(packed._SeekablePackBuffer, "flush", failed_flush)
    with pytest.raises(OSError, match="buffered storage failure"):
        packed.publish_packed_snapshot(cold, "test", original, node_id="test")
    assert packed.resolve_latest_packed(cold, "test").manifest_sha256 == accepted.manifest_sha256
    assert packed.verify_packed_snapshot(cold, accepted, reconstruct_all=True)["independently_reconstructed_files"] == 15


@pytest.mark.parametrize("fail", [False, True])
def test_parallel_file_fsync_retains_every_barrier_and_blocks_ready_until_completion(tmp_path, monkeypatch, fail):
    original = source(tmp_path / "source")
    cold, hot = tmp_path / "cold", tmp_path / "hot"
    release = packed.publish_packed_snapshot(cold, "test", original, node_id="test")
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 2)
    monkeypatch.setattr(packed, "MIN_PARALLEL_FSYNC_FILES", 1)
    monkeypatch.setattr(packed, "MATERIALIZE_FSYNC_WORKERS", 4)
    entered, proceed = Event(), Event()
    guard = Lock()
    paths = []
    native = os.fsync
    def fsync(descriptor):
        if current_thread().name.startswith("packed-fsync"):
            with guard:
                paths.append(os.readlink(f"/proc/self/fd/{descriptor}"))
            entered.set()
            assert proceed.wait(10)
            if fail:
                raise OSError("deliberate durable-file failure")
        native(descriptor)
    monkeypatch.setattr(packed.os, "fsync", fsync)
    target = hot / "test" / release.manifest["snapshot_id"]
    ready = hot / "test" / ("." + release.manifest["snapshot_id"] + ".READY.json")
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(packed.fetch_packed_snapshot, cold, hot, release)
        try:
            assert entered.wait(10)
            assert not ready.exists() and not target.exists()
        finally:
            proceed.set()
        if fail:
            with pytest.raises(OSError, match="deliberate durable-file failure"):
                future.result(timeout=20)
            assert not ready.exists() and not target.exists()
        else:
            assert future.result(timeout=20) == target and ready.is_file()
            assert len(paths) == len(set(paths)) == 15  # Every original, including empty and chunk files.
