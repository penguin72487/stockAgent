"""Local source identity needs exact closed transactions, never a loose mention."""
import hashlib
import json

import pytest

from scripts import staged_local_evidence as evidence
from stockagent.data_sync import repack_retirement as retirement, stream_repack as stream


def case(tmp_path, *, direct=False, ordinary=False, kind='blob'):
    root = tmp_path/'migration/d-cold-object-staging-v1'
    root.mkdir(parents=True)
    sha = hashlib.sha256(b'original opaque object').hexdigest()
    directory, suffix = {'blob': ('blobs', 'blob'), 'pack': ('packs', 'zip'),
                         'inventory': ('inventories', 'jsonl.gz')}[kind]
    relative = f'objects/{directory}/{sha[:2]}/{sha}.{suffix}'
    objects = {sha: {'relative': relative, 'bytes': 22}}
    snapshot, manifest_sha = 'fixture-original', 'a'*64
    manifest = f'manifests/fixture/{snapshot}.json'
    stamp = [1, 2, 0o100600, 3, 4, 5, 1]
    plan = {'versions': [{'snapshot_id': snapshot, 'sha256': manifest_sha, 'relative': manifest,
                         'signature': stamp, 'refs': [relative]}],
            'items': [{'kind': 'manifest', 'relative': manifest, 'signature': stamp},
                      {'kind': 'object', 'relative': relative, 'bytes': 22}]}
    if direct:
        plan.update(old_snapshot_id=snapshot, old_refs=[relative])
    contract = 'stockagent.current_and_research_history.v1' if ordinary else (
        'stockagent.source_local_repack_retirement.v1' if direct else 'stockagent.superseded_repack_history.v1')
    digest = stream._identity(plan)
    stage = (root.parent/'ordinary-archive/datasets/public/fixture'/('b'*64) if ordinary else
             root.parent/'stream-source-repack-v1/fixture'/manifest_sha)
    stage.mkdir(parents=True)
    journal = stage/('retirement.json' if direct else
                     ('ordinary-history-retirement-' if ordinary else 'history-retirement-')+digest+'.json')
    value = {'contract': contract, 'dataset': 'fixture', 'state': 'completed',
             'plan': plan, 'plan_sha256': digest, 'removed': [x['relative'] for x in plan['items']],
             'pending': None, 'old_manifest_sha256': manifest_sha}
    retirement.save_journal(journal, value)
    return root, objects, sha, journal


@pytest.mark.parametrize('direct,ordinary', [(False, False), (True, False), (False, True)])
@pytest.mark.parametrize('kind', ['blob', 'pack', 'inventory'])
def test_exact_closed_sources_match_all_opaque_object_types(tmp_path, direct, ordinary, kind):
    root, objects, sha, journal = case(tmp_path, direct=direct, ordinary=ordinary, kind=kind)
    result = evidence.scan(root, objects)
    assert result['matches'][sha][0]['dataset'] == 'fixture'
    assert result['matches'][sha][0]['source_manifest_sha256'] == 'a'*64
    assert not result['errors'] and not result['deletion_authorized']
    assert result['source_payloads_read'] is False and result['bytes_read'] > 0
    cached = evidence.scan(root, objects)
    assert cached['matches'] == result['matches']
    assert cached['metadata_cache_hits'] == 1 and cached['bytes_read'] == 0
    assert journal.exists()


@pytest.mark.parametrize('defect', ['running', 'pending', 'partial_cursor', 'digest', 'owner',
                                  'version_sha', 'manifest_cursor', 'redirected_sidecar'])
def test_unbound_evidence_is_retained_as_unconfirmed(tmp_path, defect):
    root, objects, sha, journal = case(tmp_path)
    value = retirement.load_journal(journal)
    if defect == 'running':
        value['state'] = 'removing'
    elif defect == 'pending':
        value['pending'] = ['next-name']
    elif defect == 'partial_cursor':
        value['removed'] = value['removed'][:-1]
    elif defect == 'digest':
        value['plan_sha256'] = '0'*64
    elif defect == 'owner':
        value['dataset'] = 'different'
    elif defect == 'version_sha':
        value['plan']['versions'][0]['sha256'] = 'invalid'
    elif defect == 'manifest_cursor':
        value['plan']['items'] = value['plan']['items'][1:]
        value['removed'] = value['removed'][1:]
    else:
        header = json.loads(journal.read_bytes())
        path = journal.parent/header['plan_ref']
        target = tmp_path/'moved-plan.json'
        path.rename(target)
        path.symlink_to(target)
    if defect != 'redirected_sidecar':
        # Preserve an intentionally mismatched filename/binding; no original
        # helper is allowed to bless it as a new complete transaction.
        journal.write_text(json.dumps(value))
    result = evidence.scan(root, objects)
    assert sha not in result['matches'] and result['errors']


def test_matching_sha_outside_a_bound_ref_is_only_a_search_candidate(tmp_path):
    root, objects, sha, journal = case(tmp_path)
    value = retirement.load_journal(journal)
    value['plan']['versions'][0]['refs'] = []
    value['plan']['comment'] = objects[sha]['relative']
    value['plan_sha256'] = stream._identity(value['plan'])
    renamed = journal.with_name('history-retirement-'+value['plan_sha256']+'.json')
    journal.unlink()
    retirement.save_journal(renamed, value)
    result = evidence.scan(root, objects)
    assert not result['matches'] and not result['errors']
