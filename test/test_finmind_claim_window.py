from concurrent.futures import Future
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace

import pytest

from downloader import download_finmind_complement as worker, finmind_json_pipeline as pipeline
from stockagent.data_sync import finmind_history_reader as history, provider_workspace


def _task(name='first', dataset='USStockPriceMinute', priority=8, kind='id_day'):
    return worker.Task(dataset, name, '2024-03-25', kind, priority, 'pending')


def _done(state='ready'):
    result = Future()
    if state == 'ready':
        result.set_result(None)
    elif state == 'error':
        result.set_exception(ValueError())
    elif state == 'cancel':
        result.cancel()
    return result


def test_ready_peer_first_no_wait_for_outstanding_claim():
    first, ready, pending = _done(), _done(), _done('pending')
    jobs = {first:_task(), pending:_task('pending'), ready:_task('peer')}
    window = dict.fromkeys([pending,ready], object())
    assert pipeline._ready_turn([],jobs,set(),window) == ()
    assert pipeline._ready_turn([first],jobs,set(),window) == (first,)
    assert pipeline._ready_turn([first,ready],jobs,set(),window) == (ready,)
    assert pipeline._ready_turn([ready,first],jobs,set(),window) == (ready,)
    assert pipeline._ready_turn([first,ready],jobs,{first},window) == (first,)
    assert pipeline._ready_turn([first,ready],jobs,{ready},window) == (first,)


@pytest.mark.parametrize('a,b', [
    (_task(priority=0),_task('peer',priority=0)),
    (_task(priority=4),_task('peer')),
    (_task(dataset='TaiwanFuturesSpreadTick'),_task('peer')),
    (_task(),_task('peer',dataset='TaiwanFuturesSpreadTick')),
    (_task(kind='year'),_task('peer')),
])
def test_no_reorder_across_lanes(a,b):
    first, ready = _done(), _done()
    assert pipeline._ready_turn([first,ready],{first:a,ready:b},set(),{ready:object()}) == (first,)


@pytest.mark.parametrize('first_state,peer_state', [
    ('error','ready'),('cancel','ready'),('ready','error'),('ready','cancel'),
])
def test_early_exit_and_faults_keep_original_turn(first_state,peer_state):
    first, ready = _done(first_state), _done(peer_state)
    jobs = {first:_task(),ready:_task('peer')}
    assert pipeline._ready_turn([first,ready],jobs,set(),{ready:object()}) == (first,)


def test_large_receipt_archive_consumes_the_same_pin_and_window(tmp_path, monkeypatch):
    root = tmp_path/'data_finmind/complement'
    root.mkdir(parents=True)
    monkeypatch.setattr(provider_workspace,'ROOT',tmp_path)
    pin = tmp_path/'pin'
    pin.write_bytes(b'pin')
    monkeypatch.setattr(history,'reader_pin',lambda:pin)
    monkeypatch.setattr(history,'retained_receipt',lambda *a: pytest.fail('scalar read'))
    names = [_task('small'),_task('large')]
    originals = {worker._task_receipt_path(root,t):t.data_id.encode() for t in names}
    calls = []
    def retained(owner, paths):
        calls.append(len(paths))
        return tuple(originals[x] for x in paths)
    monkeypatch.setattr(history,'retained_receipts',retained)
    usage = worker.shutil.disk_usage
    monkeypatch.setattr(worker.shutil,'disk_usage',lambda path:SimpleNamespace(free=2**40)
                        if path==root else usage(path))
    window = worker._ClaimedReceipts(root, names)
    for task,n in zip(names,(1,513),strict=True):
        rows = [{'stock_id':task.data_id,'date':task.partition,'close':index} for index in range(n)]
        receipt = worker._store(root,task,rows,datetime(2026,12,21,4,tzinfo=UTC),receipt_window=window)
        assert receipt['rows']==n and receipt['storage_contract_version']==(2 if n==1 else 3)
        raw = task.data_id.encode()
        folder = root/'working_incremental_v1'
        relative = (root/receipt['receipt_path']).relative_to(folder/'receipts').with_suffix('')
        assert (folder/'receipt_history'/relative/(sha256(raw).hexdigest()+'.json')).read_bytes()==raw
    assert calls==[2] and not window.values
