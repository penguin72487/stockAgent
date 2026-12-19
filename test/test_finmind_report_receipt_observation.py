"""Synthetic FinMind receipt and immutable object regression tests."""
from contextlib import nullcontext
import hashlib
import json
from pathlib import Path

import pytest

from stockagent.data_sync import dataset_migration as migration
from stockagent.data_sync import packed_metadata
from stockagent.data_sync import packed_snapshots as ps
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packing_checkpoint import SealedPackHints, SourceCensusCheckpoint


BASE = 'sponsor/report_files/receipts'
NAME = BASE + '/9991/2025Q2-financial_report.json'
DATASET = 'TaiwanStockFinancialReportFile'


def report(body):
    digest = hashlib.sha256(body).hexdigest()
    return dict(contract='finmind_private_report_originals_v1', dataset=DATASET, state='complete',
                request=dict(dataset=DATASET, data_id='9991', year=2025, quarter=2, report_category='financial_report'),
                raw_source_publish=False, object_path=f'report_files/objects/{digest[:2]}/{digest}.pdf',
                media_type='pdf', sha256=digest, bytes=len(body), observed=1)


def encoded(doc):
    return json.dumps(doc, sort_keys=True).encode()


def replace(path, data):
    p = path.parent / 'unobserved-replacement'
    p.write_bytes(data)
    p.replace(path)


@pytest.fixture
def tree(tmp_path, monkeypatch):
    source = tmp_path / 'data_finmind'
    main = source / NAME
    main.parent.mkdir(parents=True)
    body = b'%PDF-' + b'x' * 200
    doc = report(body)
    obj = source / 'sponsor' / doc['object_path']
    obj.parent.mkdir(parents=True)
    obj.write_bytes(body)
    obj.chmod(0o444)
    revision = main.parent / 'revisions' / (main.stem + '-' + doc['sha256'] + '.json')
    revision.parent.mkdir()
    revision.write_bytes(encoded(doc))
    main.write_bytes(encoded(doc))
    primary = tmp_path / 'cold'
    ps.initialize_packed_layout(primary, node_id='test')
    cold = migration.private_history_root(primary, {'private_history': {
        'enabled': True, 'relative_root': '.local-state/private-history', 'shared_export': False,
        'nas_export': False, 'source_retirement': False}})
    monkeypatch.setattr(ps, 'METADATA_MEMORY_ROWS', 2)
    monkeypatch.setattr(packed_metadata, '_metadata_scratch_location', lambda: (tmp_path, 0, False))
    return source, main, doc, obj, revision, cold


def publish(tree, *, hints=None):
    source, main, doc, obj, revision, cold = tree
    with SourceCensusCheckpoint(source.parent / 'checkpoint', lambda _, size: nullcontext(size)) as census:
        return ps.publish_packed_snapshot(cold, 'finmind-free', source, node_id='test', pack_buckets=1,
            private_partitioned_heads=True, private_observation_cohort=True, private_atomic_json_controls=True,
            local_census_turn=lambda _: nullcontext(), census_checkpoint=census, sealed_pack_hints=hints)


@pytest.mark.parametrize('name,allowed', [
    (NAME, True), (BASE + '/901234/2013Q4-annual_report.json', True),
    (BASE + '/0001/2025Q2-financial_report.json', False),
    (BASE + '/90001/2025Q2-financial_report.json', False),
    (BASE + '/9991/2012Q3-financial_report.json', False),
    (BASE + '/9991/2025Q1-annual_report.json', False),
    (BASE + '/9991/2025Q5-financial_report.json', False),
    (BASE + '/9991/2025Q2-any.json', False),
    (BASE + '/9991/revisions/2025Q2-financial_report.json', False),
    ('sponsor/report_files/objects/aa/test.json', False),
    ('sponsor/report_files/status.json', False), ('sponsor/report_files/receipts2/test.json', False),
    (NAME + '.tmp', False), ('../' + NAME, False),
])
def test_only_producer_names(name, allowed):
    assert ps._is_atomic_json_control(Path('data_finmind'), name) is allowed
    assert not ps._is_atomic_json_control(Path('data_other'), name)


@pytest.mark.parametrize('mutation', [
    {'contract':'x'}, {'state':'failed'}, {'dataset':'x'}, {'raw_source_publish':True},
    {'object_path':'../report_files/objects/a.pdf'}, {'sha256':'0'*64}, {'media_type':'x'},
    {'bytes':True}, {'bytes':99}, {'bytes':96*1024**2+1}, {'request':{}},
    {'request':dict(dataset=DATASET, data_id='9992', year=2025, quarter=2, report_category='financial_report')},
    {'request':dict(dataset=DATASET, data_id='9991', year=2025, quarter=2.0, report_category='financial_report')},
])
def test_invalid_binding_is_rejected(mutation):
    with pytest.raises(SnapshotError, match='invalid FinMind report'):
        ps._finmind_report_binding(NAME, report(b'X' * 100) | mutation)


def test_changing_receipt_during_pack_keeps_one_fd_version(tree, tmp_path, monkeypatch):
    source, main, doc, obj, revision, cold = tree
    current = encoded(doc | {'observed':200, 'unchanged':True})
    original = ps._write_pack
    def changed(*args, **kwargs):
        replace(main, current)
        return original(*args, **kwargs)
    monkeypatch.setattr(ps, '_write_pack', changed)
    release = publish(tree)
    restored = ps.fetch_packed_snapshot(cold, tmp_path / 'restored', release)
    assert (restored / NAME).read_bytes() == current
    for p in (obj, revision):
        assert (restored / p.relative_to(source)).read_bytes() == p.read_bytes()


@pytest.mark.parametrize('legacy', [False, True])
def test_resumed_census_reclassifies_only_the_known_receipt(tree, tmp_path, monkeypatch, legacy):
    source, main, doc, obj, revision, cold = tree
    original = ps._is_atomic_json_control
    canonical = ps._canonical_json_bytes
    def old_binding(value):
        if isinstance(value, dict) and value.get('contract') == 'source_census_checkpoint_v1':
            value = dict(value)
            value.pop('finmind_incremental_namespace_observation', None)
        return canonical(value)
    def refused(*args, **kwargs):
        raise SnapshotError('interrupted before first write')
    with monkeypatch.context() as old:
        if legacy:
            old.setattr(ps, '_canonical_json_bytes', old_binding)
        old.setattr(ps, '_is_atomic_json_control', lambda s, n: n != NAME and original(s, n))
        old.setattr(ps, '_write_pack', refused)
        with pytest.raises(SnapshotError, match='interrupted'):
            publish(tree)
    next_doc = encoded(doc | {'observed':3333})
    replace(main, next_doc)
    with monkeypatch.context() as resumed:
        resumed.setattr(ps, '_collect_entries', lambda *a, **kw: pytest.fail('repeated source census'))
        release = publish(tree)
    restored = ps.fetch_packed_snapshot(cold, tmp_path / 'resumed', release)
    assert (restored / NAME).read_bytes() == next_doc


@pytest.mark.parametrize('fault', ['absent_object','absent_revision','wrong_size','wrong_body','outside_census'])
def test_missing_dependency_prevents_commit_and_invalidates_census(tree, tmp_path, monkeypatch, fault):
    source, main, doc, obj, revision, cold = tree
    if fault == 'absent_object':
        obj.unlink()
    elif fault == 'absent_revision':
        revision.unlink()
    elif fault == 'wrong_size':
        replace(main, encoded(doc | {'bytes':doc['bytes'] + 1}))
    elif fault == 'wrong_body':
        replace(obj, b'Y' * doc['bytes'])
    else:
        original = ps._write_pack
        def changed(*args, **kwargs):
            replace(main, encoded(report(b'Z' * 250)))
            return original(*args, **kwargs)
        monkeypatch.setattr(ps, '_write_pack', changed)
    with pytest.raises(SnapshotError, match='report outside observed cohort'):
        publish(tree)
    assert json.loads((tmp_path / 'checkpoint/census.json').read_text())['state'] == 'superseded'
    assert not (cold / 'heads/finmind-free/test.json').exists()


@pytest.mark.parametrize('which', ['object','revision'])
def test_original_immutable_dependencies_replace_even_same_bytes_rejected(tree, monkeypatch, which):
    source, main, doc, obj, revision, cold = tree
    original = ps._write_pack
    def changed(*args, **kwargs):
        target = obj if which == 'object' else revision
        replace(target, target.read_bytes())
        return original(*args, **kwargs)
    monkeypatch.setattr(ps, '_write_pack', changed)
    with pytest.raises(SnapshotError, match='source file changed'):
        publish(tree)


def test_unrelated_source_cannot_bypass_stat(tree, monkeypatch):
    source, main, doc, obj, revision, cold = tree
    extra = source / 'sponsor/report_files/status.json'
    extra.write_bytes(b'{}')
    original = ps._write_pack
    def changed(*args, **kwargs):
        replace(extra, b'{"x":1}')
        return original(*args, **kwargs)
    monkeypatch.setattr(ps, '_write_pack', changed)
    with pytest.raises(SnapshotError, match='source file changed'):
        publish(tree)


def test_unreadable_or_malformed_receipt_held(tree):
    source, main, doc, obj, revision, cold = tree
    replace(main, b'{broken')
    with pytest.raises((ValueError, SnapshotError)):
        publish(tree)


def test_selected_alias_change_after_read_does_not_taint_observation(tree, monkeypatch):
    source, main, doc, obj, revision, cold = tree
    current = main.read_bytes()
    entry = ps._SourceEntry(NAME, 'file', 0o644, atomic_json_control=True)
    original = ps.open_readonly_no_symlinks
    def opened(path):
        fd = original(path)
        replace(main, encoded(doc | {'observed':999}))
        return fd
    monkeypatch.setattr(ps, 'open_readonly_no_symlinks', opened)
    assert ps._read_atomic_json_control(source, entry) == current
    assert ps._entry_from_record(ps._entry_record(entry)).finmind_report == entry.finmind_report
    assert entry.finmind_report == (doc['sha256'], doc['bytes'], 'pdf')
    assert 'finmind_report' not in entry.inventory_row()


def test_reused_hint_rechecks_new_receipt_digest(tree, tmp_path, monkeypatch):
    source, main, doc, obj, revision, cold = tree
    root = tmp_path / 'hints'
    def hints():
        return SealedPackHints(root, cold, source, 'finmind-free')
    original = ps._guard_observation_cohort
    def interrupted(*args, **kwargs):
        original(*args, **kwargs)
        raise SnapshotError('interrupted after sealing')
    with monkeypatch.context() as first:
        first.setattr(ps, '_guard_observation_cohort', interrupted)
        with pytest.raises(SnapshotError, match='interrupted after sealing'):
            publish(tree, hints=hints())
    assert list(root.glob('*.json'))
    current = encoded(doc | {'observed':888})
    replace(main, current)
    checkpoint = hints()
    release = publish(tree, hints=checkpoint)
    assert checkpoint.statistics['objects_loaded'] >= 1
    restored = ps.fetch_packed_snapshot(cold, tmp_path / 'reused', release)
    assert (restored / NAME).read_bytes() == current
