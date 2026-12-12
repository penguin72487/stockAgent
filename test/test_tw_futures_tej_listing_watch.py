import json
import sqlite3

import pytest

from scripts.watch_tw_futures_tej_listing_priority import TABLE_ID, observe
from test_tej_planning import registry as registry


def test_observer_reads_owner_state_and_rejects_changed_scope(tmp_path):
    request = {'company_labels': ['CCF201104==>CCF'], 'date_labels': [],
               'source_key_mode': 1, 'key_layout_contract': 'native_company_observed_snapshot_key1_v1',
               'frequency': 'snapshot', 'fields': ['Listed Date']}
    plan = {'requests': [{'table_id': TABLE_ID, 'request': request}]}
    registration = {'tasks': [{'task_id': 'task1'}]}
    with sqlite3.connect(tmp_path / 'queue.sqlite3') as db:
        db.executescript('''
            CREATE TABLE tables(table_id TEXT, fields_json TEXT);
            CREATE TABLE tasks(task_id TEXT, table_id TEXT, scope_contract TEXT,
                               request_json TEXT, state TEXT, actual_rows INTEGER,
                               receipt_path TEXT, last_error_code TEXT);
        ''')
        db.execute('INSERT INTO tables VALUES (?,?)', (TABLE_ID, '["Listed Date"]'))
        db.execute('INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?)',
                   ('task1', TABLE_ID, 'editable_source_scope_v1', json.dumps(request),
                    'pending', None, None, None))
    status = observe(tmp_path, plan, registration)
    assert status['state_counts'] == {'pending': 1}
    assert status['provider_calls'] == 0
    assert status['training_admitted'] is False
    changed = dict(request, company_labels=['CCF201105==>CCF'])
    with sqlite3.connect(tmp_path / 'queue.sqlite3') as db:
        db.execute('UPDATE tasks SET request_json=?', (json.dumps(changed),))
    with pytest.raises(ValueError, match='scope differs'):
        observe(tmp_path, plan, registration)
    # An unchanged contract menu does not authorize a different source field
    # rectangle under the same retained task identity.
    with sqlite3.connect(tmp_path / 'queue.sqlite3') as db:
        db.execute('UPDATE tasks SET request_json=?',
                   (json.dumps(dict(request, fields=['Expiration Moon'])),))
    with pytest.raises(ValueError, match='scope differs'):
        observe(tmp_path, plan, registration)


@pytest.mark.parametrize('fault',[None,'missing_child','changed_axis','changed_membership'])
def test_observer_follows_only_verified_complete_native_membership_partitions(registry,monkeypatch,fault):
    from contextlib import closing
    from downloader.tej_desktop_attempts import defer_unsent_prequery
    from downloader.tej_history import connect,task_request,compact_request
    from scripts import watch_tw_futures_tej_listing_priority as watcher
    from test_tej_selector_geometry import membership_failure
    from test_tej_prequery_recovery import HealthyReadback

    root,_=registry
    parent,request,sidecar,*_=membership_failure(root,companies=4,missing=(1,3))
    native=defer_unsent_prequery(root,parent['task_id'],HealthyReadback(),allow_company_partition=True)
    monkeypatch.setattr(watcher,'TABLE_ID',parent['table_id'])
    plan={'requests':[{'table_id':parent['table_id'],'request':request}]}
    registration={'tasks':[{'task_id':parent['task_id']}]}
    if fault=='changed_membership':
        sidecar.write_bytes(sidecar.read_bytes()+b'\n')
    elif fault in ('missing_child','changed_axis'):
        with closing(connect(root)) as db,db:
            identifier=native['replacement_task_ids'][0]
            if fault=='missing_child':db.execute('DELETE FROM tasks WHERE task_id=?',(identifier,))
            else:
                row=dict(db.execute('SELECT * FROM tasks WHERE task_id=?',(identifier,)).fetchone())
                query=task_request(root,row);query['date_labels']=query['date_labels'][:-1]
                definition=dict(db.execute('SELECT * FROM tables WHERE table_id=?',(parent['table_id'],)).fetchone())
                db.execute('UPDATE tasks SET request_json=? WHERE task_id=?',
                    (json.dumps(compact_request(query,definition)),identifier))
    if fault:
        with pytest.raises(ValueError):watcher.observe(root,plan,registration)
    else:
        result=watcher.observe(root,plan,registration)
        assert result['state_counts']=={'pending':2}
        assert result['root_state_counts']=={'superseded_company_membership_v1':1}
        assert {r['task_id'] for r in result['items']}==set(native['replacement_task_ids'])
        assert result['replacement_evidence'][0]['original_request_rows']==12
        assert result['provider_calls']==0 and result['training_admitted'] is False
        # A missing selector leaf must not hide completed available receipts,
        # but generic source/transport errors cannot trigger partial readback.
        absent=set(result['replacement_evidence'][0]['currently_absent_child_task_ids'])
        assert len(absent)==1
        for row in result['items']:
            row.update(state='pending' if row['task_id'] in absent else 'complete',
                last_error_code='source_company_labels_absent_fragment' if row['task_id'] in absent else None)
        assert watcher.available_sources_settled(result)
        missing=next(row for row in result['items'] if row['task_id'] in absent)
        missing['last_error_code']='desktop_transport_unavailable_before_preview'
        assert not watcher.available_sources_settled(result)
        missing.update(last_error_code='source_company_labels_absent_fragment',state='running')
        assert not watcher.available_sources_settled(result)
