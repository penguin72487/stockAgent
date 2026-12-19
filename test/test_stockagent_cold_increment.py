"""Extend the signed locator in memory. No payload access is needed for application."""
from copy import deepcopy

import pytest

from tools import stockagent_cold_increment as follow


def view():
    tag = 'a'*64
    old = dict(contract=follow.cold.CONTRACT, seed='1'*64, scope=tag, atlas_scope=tag,
               batches={'okx-0': {'receipt': tag}}, rows={'1': {}}, counts={'tables': 1, 'files': 2})
    token = 'b'*64
    main = 'daily/_working_incremental_v1/' + 'a'*24 + '/sample.parquet.manifest.json.parts'
    row = dict(market='okx', batch='okx-1', primary=2, grain=65536, atlas=tag, cohort=tag,
               folder=main, primary_folder=main, primary_generation=tag, primary_control_sha256=tag)
    batch = dict(receipt=token, index_sha256=token, pack_sha256=token, signature=[0, 7, 40, 2, 3])
    update = dict(contract=follow.CONTRACT, parent=token, parent_stage=old['seed'], seed='2'*64,
                  parent_receipts=follow.fingerprint(old['batches']), tables_by_batch={'okx-1': 1},
                  receipts=follow.fingerprint({**old['batches'], 'okx-1': batch}),
                  scope=tag, atlas_scope=tag, passed_tables=2, passed_batches=2,
                  rows={'2': row}, batches={'okx-1': batch},
                  counts=dict(tables=1, files=1, alone=1, local=0, requires_primary=0, pack_bytes=40))
    return old, token, update


def test_disjoint_and_repeat():
    old, token, inc = view()
    before = deepcopy(old)
    current = follow.extend(old, token, inc)
    assert old == before and current['counts']['tables'] == 2 and current['counts']['files'] == 3
    with pytest.raises(ValueError):
        follow.extend(current, token, inc)
    assert old == before


@pytest.mark.parametrize('field', ['contract', 'parent', 'parent_stage', 'atlas_scope', 'scope',
                                    'parent_receipts', 'receipts', 'passed_batches', 'passed_tables'])
def test_wrong_chain(field):
    old, token, update = view()
    with pytest.raises(ValueError):
        follow.extend(old, token, {**update, field: '0'*64})


@pytest.mark.parametrize('field,value', [('batch', 'binance-2'), ('market', 'binance'), ('atlas', 'x'),
                                         ('primary', True), ('folder', '../bad'), ('primary_folder', '/bad'),
                                         ('primary_generation', 'bad'), ('grain', 8192)])
def test_wrong_route(field, value):
    old, token, update = view()
    update['rows']['2'][field] = value
    with pytest.raises(ValueError):
        follow.extend(old, token, update)


@pytest.mark.parametrize('case', ['table', 'batch', 'count', 'file', 'scope'])
def test_overlap_or_accounting(case):
    old, token, update = view()
    if case == 'table':
        update['rows']['1'] = update['rows'].pop('2')
    if case == 'batch':
        update['batches']['okx-0'] = update['batches'].pop('okx-1')
    if case == 'count':
        update['counts']['alone'] = 0
    if case == 'file':
        update['counts']['pack_bytes'] = 0
    if case == 'scope':
        update['seed'] = old['seed']
    with pytest.raises(ValueError):
        follow.extend(old, token, update)
