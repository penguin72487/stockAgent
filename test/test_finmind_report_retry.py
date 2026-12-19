"""Private cohort recovery. No collector, provider, actual publication or live locks."""
from contextlib import ExitStack, nullcontext
from datetime import UTC, datetime, timedelta
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from downloader import finmind_report_files as sponsor
from stockagent.data_sync import packed_metadata
from stockagent.data_sync import packed_snapshots as pack
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.finmind_history_reader import SCOPES
from stockagent.data_sync.packing_checkpoint import SourceCensusCheckpoint
from test_finmind_report_receipt_observation import report, tree, replace, encoded

DATASET = 'finmind-free'
LABEL = 'sponsor/report_files/receipts/3716/2025Q2-financial_report.json'
ROW = dict(stock_id='3716', year=2025, quarter=2, category='financial_report')
STAGE = 'rechecking_merged_physical_source'


def _checkpoint(t, stack, ram=True):
    memory = None
    if ram:
        memory = stack.enter_context(SourceCensusCheckpoint(
            t.memory, lambda p, n: nullcontext(0), volatile_scope=str(t.disk)))
    return stack.enter_context(SourceCensusCheckpoint(
        t.disk, lambda p, n: nullcontext(n), memory_checkpoint=memory, durable_census=ram))


def _run(t, checkpoint, **options):
    return pack.publish_packed_snapshot(t.cold, DATASET, t.source, **t.options,
        finmind_history_anchor_sha256=t.base.manifest_sha256, volatile_finmind_metadata=True,
        census_checkpoint=checkpoint, **options)


@pytest.fixture
def interrupted(tmp_path, monkeypatch):
    t = SimpleNamespace(source=tmp_path/'data_finmind', operation=tmp_path/'operation',
                        cold=tmp_path/'cold/.local-state/private-history',
                        memory=tmp_path/'ram', disk=tmp_path/'disk')
    t.cold.mkdir(parents=True)
    (t.cold/'private-history.json').write_text('{"shared_export":false,"nas_export":false,"source_retirement":false}')
    for folder in SCOPES:
        (t.source/folder).mkdir(parents=True)
        (t.source/folder/'fixed').write_bytes(folder.encode())
    (t.source/'other.parquet').write_bytes(b'fixed')
    for n in range(15):
        (t.source/f'prior{n}.parquet').write_bytes(f'prior item {n}'.encode())
    t.options = dict(node_id='test', pack_buckets=1, private_partitioned_heads=True,
                     private_observation_cohort=True, private_atomic_json_controls=True,
                     local_census_turn=lambda _: nullcontext())
    monkeypatch.setattr(pack, 'METADATA_MEMORY_ROWS', 1)
    monkeypatch.setattr(pack, '_finmind_index_budgets', lambda: (8*1024**2, 8*1024**2))
    monkeypatch.setattr(pack, 'FINMIND_RETAINED_INVENTORY_RAM_BYTES', 2*1024**2)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    t.base = pack.publish_packed_snapshot(t.cold, DATASET, t.source, **t.options)
    t.head = t.base.head_path.read_bytes()
    t.path = t.source/LABEL
    body = b'%PDF-' + b'X' * 256
    t.doc = report(body)
    t.doc['request']['data_id'] = ROW['stock_id']
    t.doc.update(source_checked_at_utc='2026-12-15T16:51:00+00:00', unchanged=True)
    t.obj = t.source/'sponsor'/t.doc['object_path']
    t.obj.parent.mkdir(parents=True)
    t.obj.write_bytes(body)
    sponsor._publish_report(t.path, ROW, t.doc, None)
    t.revision = t.path.parent/'revisions'/f"{t.path.stem}-{t.doc['sha256']}.json"
    t.attempt = t.operation/'attempts'/DATASET/('b'*32+'.json')
    t.attempt.parent.mkdir(parents=True)
    started = (datetime.now(UTC)-timedelta(seconds=1)).isoformat()
    observed = pack._is_atomic_json_control

    def replace_at_final(event):
        if event['stage'] == STAGE and event.get('phase_completed_items') == 0:
            sponsor._publish_report(t.path, ROW, {**t.doc, 'source_checked_at_utc':'2026-12-16T02:38:00+00:00'},
                                    sponsor._report_stamp(t.path))

    with monkeypatch.context() as old:
        old.setattr(pack, '_is_atomic_json_control', lambda s, n: n != LABEL and observed(s,n))
        with pytest.raises(SnapshotError, match='source file changed while packing') as error:
            with ExitStack() as stack:
                _run(t, _checkpoint(t, stack), progress=replace_at_final)
    assert str(error.value) == 'source file changed while packing: ' + str(t.path)
    assert t.head == t.base.head_path.read_bytes()
    assert all(json.loads((where/'census.json').read_bytes())['state']=='superseded' for where in (t.disk,t.memory))
    assert json.loads((t.disk/'census.json').read_bytes())['summary']['files'] == 19
    t.failure = dict(error=str(error.value), error_type='SnapshotError', attempts=68,
                     attempt_id=t.attempt.stem, started_at_utc=started)
    t.receipt = dict(**t.failure, domain='host_private', state='waiting_retry', source=str(t.source),
                     finished_at_utc=datetime.now(UTC).isoformat(),
                     reader_publication_turn_sha256=t.base.manifest_sha256)
    t.attempt.write_bytes(encoded(t.receipt))
    return t


@pytest.mark.parametrize('ram,legacy', [(True, False), (False, False), (False, True)])
def test_exact_report_only_interruption_keeps_old_head_and_resumes_without_source_walk(interrupted, monkeypatch, ram, legacy):
    t = interrupted
    if legacy:
        # Pre-fix E markers counted the D virtual base. The SQLite data did not.
        p = t.disk/'census.json'
        record = json.loads(p.read_bytes())
        record['summary']['files'] += len(SCOPES)
        record['summary']['directories'] += len(SCOPES)
        record['summary']['logical_bytes'] += sum(len(folder.encode()) for folder in SCOPES)
        p.write_bytes(encoded(record))
        t.receipt['finished_at_utc'] = datetime.now(UTC).isoformat()
        t.attempt.write_bytes(encoded(t.receipt))
    old = t.path.read_bytes()
    record = (t.disk/'census.json').read_bytes()
    log = []
    monkeypatch.setattr(pack, '_collect_entries', lambda *a, **k:pytest.fail('repeated source walk'))

    def observe(event):
        log.append(event)
        if event['stage'] == STAGE and event.get('phase_completed_items') == 0:
            sponsor._publish_report(t.path, ROW, {**t.doc, 'source_checked_at_utc':'2026-12-16T02:55:00+00:00'},
                                    sponsor._report_stamp(t.path))

    with ExitStack() as stack:
        checkpoint = _checkpoint(t, stack, ram)
        retry = pack._finmind_report_retry(t.operation, t.source, t.failure, checkpoint)
        assert retry and retry.member == LABEL and bool(retry.routed) == ram
        version = _run(t, checkpoint, progress=observe, finmind_report_retry=retry)
    assert t.base.head_path.read_bytes() != t.head
    assert (t.disk/'census.json').read_bytes() == record
    assert old != t.path.read_bytes()
    assert not any(v['stage']=='censusing_source' for v in log)
    assert any(v['stage']=='source_fences_verified' for v in log)
    if ram:
        assert max(v.get('source_hash_reused_files',0) for v in log) == 16
    else:
        assert any(v['stage']=='reading_source_census_checkpoint' for v in log)
    for release in (t.base,version):
        assert pack.verify_packed_snapshot(t.cold, release, reconstruct_all=True)['independently_reconstructed_files'] >= 4
    restored = pack.fetch_packed_snapshot(t.cold,t.operation.parent/'restored',version)
    assert (restored/LABEL).read_bytes()==old
    assert all((restored/p.relative_to(t.source)).read_bytes()==p.read_bytes() for p in (t.obj,t.revision))
    assert all((restored/folder/'fixed').read_bytes()==folder.encode() for folder in SCOPES)


@pytest.mark.parametrize('damage', ['old_attempt','other_source','unrelated','wrong_clock','wrong_domain','sealed',
                                    'memory_only','wrong_boot_scope'])
def test_precise_failure_authority_is_required(interrupted, damage):
    t = interrupted
    if damage == 'old_attempt':
        t.failure['attempts'] -= 1
    elif damage == 'other_source':
        t.receipt['source'] = str(t.operation)
    elif damage == 'unrelated':
        t.receipt['error'] = t.failure['error'] = 'source file changed while packing: ' + str(t.obj)
    elif damage == 'wrong_clock':
        t.receipt['finished_at_utc'] = t.receipt['started_at_utc']
    elif damage == 'wrong_domain':
        t.receipt['domain'] = 'unregistered'
    elif damage == 'sealed':
        path = t.disk/'census.json'
        path.write_bytes(encoded({**json.loads(path.read_bytes()), 'state':'sealed'}))
    elif damage == 'memory_only':
        (t.disk/'census.json').unlink()
    t.attempt.write_bytes(encoded(t.receipt))
    with ExitStack() as stack:
        checkpoint = _checkpoint(t,stack)
        if damage == 'wrong_boot_scope':
            checkpoint.memory_checkpoint.volatile_scope='other'
        retry = pack._finmind_report_retry(t.operation,t.source,t.failure,checkpoint)
        if damage == 'wrong_boot_scope':
            assert retry and not retry.routed
        else:
            assert retry is None


@pytest.mark.parametrize('damage', ['binding','anchor','receipt_drift','disk_sha','memory_sha','raw','new_revision'])
def test_repair_cannot_bypass_source_or_checkpoint_protection(interrupted, damage):
    t = interrupted
    with ExitStack() as stack:
        checkpoint = _checkpoint(t,stack,ram=damage!='disk_sha')
        retry = pack._finmind_report_retry(t.operation,t.source,t.failure,checkpoint)
        assert retry
        options = {}
        if damage == 'binding':
            options['excluded_subtrees'] = ['a-new-exclusion']
        elif damage == 'anchor':
            retry = pack.dataclasses.replace(retry,anchor='a'*64)
        elif damage == 'receipt_drift':
            t.attempt.write_bytes(encoded({**t.receipt, 'state':'done'}))
        elif damage in ('disk_sha','memory_sha'):
            where = t.disk if damage=='disk_sha' else t.memory
            with (where/'census.sqlite').open('r+b') as f:
                f.write(b'BAD!')
        elif damage == 'raw':
            replace(t.source/'other.parquet',b'other')
        elif damage == 'new_revision':
            changed = report(b'%PDF-'+b'Y'*256)
            changed['request']['data_id']=ROW['stock_id']
            replace(t.path,encoded(changed))
        with pytest.raises(SnapshotError):
            _run(t,checkpoint,finmind_report_retry=retry,**options)
    assert t.head == t.base.head_path.read_bytes()


def test_unbound_revision_with_right_name_and_object_is_refused(tree):
    source, main, doc, obj, revision, cold = tree
    revision.write_bytes(encoded({**doc,'sha256':'0'*64}))
    with pytest.raises(SnapshotError, match='FinMind report'):
        pack.publish_packed_snapshot(cold, DATASET, source, node_id='test', pack_buckets=1,
            private_partitioned_heads=True, private_observation_cohort=True, private_atomic_json_controls=True,
            local_census_turn=lambda _:nullcontext())
