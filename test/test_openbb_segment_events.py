import json
from pathlib import Path
import sqlite3

import pytest
import duckdb
from test_finmind_date_events import daemon

from scripts.openbb_l1_segment_events import SegmentFacts,SegmentProofUnavailable


def source(path):
    c=sqlite3.connect(path);c.row_factory=sqlite3.Row
    c.execute('CREATE TABLE archive_meta(key TEXT PRIMARY KEY,value TEXT,updated_at TEXT)')
    c.execute('CREATE TABLE l1_compaction_segments(segment_id TEXT PRIMARY KEY,endpoint TEXT NOT NULL,'
              'output_path TEXT NOT NULL UNIQUE,source_files INTEGER NOT NULL,source_rows INTEGER NOT NULL,'
              'source_bytes INTEGER NOT NULL,output_rows INTEGER NOT NULL,output_bytes INTEGER NOT NULL,'
              'schema_fingerprint TEXT NOT NULL,updated_at TEXT NOT NULL,status TEXT NOT NULL)')
    c.commit();return c


def insert(c,n,endpoint='E',schema='s'):
    c.execute('INSERT INTO l1_compaction_segments VALUES(?,?,?,?,?,?,?,?,?,?,?)',
              (str(n),endpoint,f'/output/{n}.parquet',2,3,4,3,5,schema,f'2026-01-{n%28+1:02}','success'))
    c.commit()


def oracle(c):
    return {r['endpoint']:dict(r) for r in c.execute("SELECT endpoint,COUNT(*) segment_count,COUNT(DISTINCT schema_fingerprint) schema_variants,"
        "SUM(source_files) source_files,SUM(output_rows) rows,SUM(source_bytes) input_bytes,SUM(output_bytes) output_bytes,MAX(updated_at) updated_at "
        "FROM l1_compaction_segments WHERE status='success' GROUP BY endpoint")}


def test_segment_contract_and_min_max_schema_counts_follow_only_mutations(tmp_path):
    c=source(tmp_path/'archive.sqlite3')
    for n in range(120):insert(c,n,'E' if n%2 else 'F','s'+str(n%3))
    for step in range(6):
        if step==1:insert(c,130,schema='new')
        if step==2:c.execute("UPDATE l1_compaction_segments SET status='stale' WHERE segment_id='1'");c.commit()
        if step==3:c.execute("DELETE FROM l1_compaction_segments WHERE segment_id='3'");c.commit()
        if step==4:c.execute("UPDATE l1_compaction_segments SET endpoint='F',schema_fingerprint='new',source_files=9,updated_at='2099-01-01' WHERE segment_id='5'");c.commit()
        facts=SegmentFacts(c);facts.update()
        assert facts.endpoint_statistics()==oracle(c)
        if step:assert facts.metrics['source_rows_read']<=1
        c.commit()
    # The normal path must not group or enumerate the complete source table.
    sql=[];c.set_trace_callback(sql.append);SegmentFacts(c).update()
    assert not any('FROM l1_compaction_segments' in q and 'WHERE segment_id' not in q for q in sql)


def test_lost_segment_journal_and_replacement_conflicts_fail_closed(tmp_path):
    c=source(tmp_path/'archive.sqlite3');insert(c,1)
    facts=SegmentFacts(c);facts.update();c.commit()
    with pytest.raises(sqlite3.IntegrityError,match='explicit delete'):
        c.execute("INSERT OR REPLACE INTO l1_compaction_segments SELECT 'other',endpoint,output_path,source_files,source_rows,source_bytes,output_rows,output_bytes,schema_fingerprint,updated_at,status FROM l1_compaction_segments")
    c.rollback();insert(c,2);c.execute('DELETE FROM l1_segment_changes_v1');c.commit()
    with pytest.raises(SegmentProofUnavailable,match='journal'):SegmentFacts(c).update()


def test_segment_private_corruption_cannot_become_an_incremental_proof(tmp_path):
    c=source(tmp_path/'archive.sqlite3');insert(c,1)
    facts=SegmentFacts(c);facts.update();c.commit()
    c.execute("UPDATE l1_segment_facts_v1 SET body=?",(b'[]',));c.commit()
    c.execute("UPDATE l1_compaction_segments SET output_rows=9 WHERE segment_id='1'");c.commit()
    with pytest.raises(SegmentProofUnavailable,match='corrupt'):SegmentFacts(c).update()


def test_complete_compactor_uses_event_bound_footers_sql_and_view_readback(tmp_path,daemon,monkeypatch):
    from test_openbb_l1_compaction import _publish_tasks,_incremental_args
    from scripts import compact_openbb_l1 as compactor
    import pyarrow as pa
    import pyarrow.parquet as pq
    output=tmp_path/'data_openBB';_publish_tasks(output,['aa','bb','cc','dd'])
    monkeypatch.chdir(tmp_path);monkeypatch.setenv('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET',str(daemon))
    args=[*_incremental_args(output),'--incremental-metadata-audit','--incremental-segment-events',
          '--incremental-member-counts','--incremental-unassigned-index','--incremental-view-publication']
    assert compactor.run([*args,'--force-full-source-audit'])==0
    def receipt():return json.loads((output/'_state/l1_compaction_latest.json').read_bytes())
    first=receipt();assert first['active_segments']==2
    for _ in range(2):
        assert compactor.run(args)==0
        warm=receipt()
        assert warm['derivative_metadata_audit']['footer_open_attempts']==0
        assert warm['derivative_metadata_audit']['segment_events']['segments_selected']==0
        attempt=json.loads((output/'_state/l1_compaction_attempt_latest.json').read_bytes())
        assert attempt['view_publication_proof']['state']=='reused_incremental_inputs'
    with duckdb.connect(str(output/'openbb_l1.duckdb'),read_only=True) as d:
        assert d.execute('SELECT COUNT(*) FROM openbb_l1_equity_price_historical').fetchone()[0]==4
    # Same task state and path, different derivative contents: its OS-visible
    # event alone invalidates the old footer proof and schedules repair.
    c=sqlite3.connect(output/'_state/openbb_archive.sqlite3')
    path=Path(c.execute("SELECT output_path FROM l1_compaction_segments WHERE status='success' LIMIT 1").fetchone()[0]);c.close()
    pq.write_table(pa.table({'different':[1,2,3]}),path)
    assert compactor.run(args)==0
    changed=receipt()
    assert changed['stale_segments']==1 and changed['active_segments']==2
    assert changed['derivative_metadata_audit']['segment_events']['segments_selected']<=3
    with duckdb.connect(str(output/'openbb_l1.duckdb'),read_only=True) as d:
        assert d.execute('SELECT COUNT(*) FROM openbb_l1_equity_price_historical').fetchone()[0]==4


def test_segment_audit_pending_survives_crash_between_fact_and_scope_consumption(tmp_path,daemon,monkeypatch):
    from test_openbb_l1_compaction import _publish_tasks,_incremental_args
    from scripts import compact_openbb_l1 as compactor
    from scripts.openbb_l1_segment_events import SegmentEvents
    output=tmp_path/'data_openBB';_publish_tasks(output,['aa','bb'])
    monkeypatch.chdir(tmp_path);monkeypatch.setenv('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET',str(daemon))
    args=[*_incremental_args(output),'--incremental-metadata-audit','--incremental-segment-events','--incremental-view-publication']
    assert compactor.run([*args,'--force-full-source-audit'])==0
    c=compactor._open_manifest(output/'_state/openbb_archive.sqlite3')
    try:
        c.execute("UPDATE l1_compaction_segments SET output_rows=output_rows+1 WHERE status='success'");c.commit()
        # A completed facts transaction can precede a terminated audit attempt.
        SegmentFacts(c).update()
        with pytest.raises(RuntimeError,match='interrupt'):
            event=SegmentEvents(c,repository=tmp_path,output_dir=output,socket_path=daemon,contract='a'*64)
            try:assert len(event.candidates)==1;raise RuntimeError('interrupt')
            finally:event.close()
        event=SegmentEvents(c,repository=tmp_path,output_dir=output,socket_path=daemon,contract='a'*64)
        try:
            assert len(event.candidates)==1
            with pytest.raises(SegmentProofUnavailable,match='audited'):event.bound_root()
        finally:event.close()
    finally:c.close()


def test_grouped_view_growth_reuses_unchanged_physical_proofs(tmp_path,daemon,monkeypatch):
    from test_openbb_l1_compaction import _publish_tasks,_incremental_args
    from scripts import compact_openbb_l1 as compactor
    endpoint=compactor.SCHEMA_GROUPED_ENDPOINT
    output=tmp_path/'data_openBB'
    _publish_tasks(output,[f'task-{n}' for n in range(8)],endpoint=endpoint)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET',str(daemon))
    args=[*_incremental_args(output),'--incremental-metadata-audit','--incremental-segment-events',
          '--incremental-view-publication','--schema-grouped-sec-views']
    args[args.index('--max-files-per-segment')+1]='1'
    assert compactor.run([*args,'--force-full-source-audit'])==0
    c=sqlite3.connect(output/'_state/openbb_archive.sqlite3')
    old={str(Path(r[0])) for r in c.execute("SELECT output_path FROM l1_compaction_segments WHERE status='success'")}
    c.close()
    # A new SQL member must not discard unchanged physical-schema receipts.
    # Neither a footer open nor a fresh global stat fence is necessary for
    # these eight inode-covered sources.
    opens=[];stats=[]
    from stockagent.live.source_event_index import SourceFrame
    source_calls=[];original_live=SourceFrame.live
    def tracked_live(*a,**kw):source_calls.append(True);return original_live(*a,**kw)
    monkeypatch.setattr(SourceFrame,'live',tracked_live)
    original_open=compactor.pq.ParquetFile;original_stat=compactor._view_file_signature
    def tracked_open(path,*a,**kw):
        if str(path) in old:opens.append(str(path))
        return original_open(path,*a,**kw)
    def tracked_stat(path):
        if str(path) in old:stats.append(str(path))
        return original_stat(path)
    monkeypatch.setattr(compactor.pq,'ParquetFile',tracked_open)
    monkeypatch.setattr(compactor,'_view_file_signature',tracked_stat)
    _publish_tasks(output,['added'],endpoint=endpoint)
    assert compactor.run(args)==0
    receipt=json.loads((output/'_state/l1_compaction_latest.json').read_bytes())
    assert receipt['view_endpoint_actions'][endpoint]=='rebuilt_schema_groups'
    assert receipt['active_segments']==9
    assert len(source_calls)==3
    attempt=json.loads((output/'_state/l1_compaction_attempt_latest.json').read_bytes())
    assert attempt['view_publication_proof']['physical_receipts']['batch_rows']==8
    assert not opens and not stats
    with duckdb.connect(str(output/'openbb_l1.duckdb'),read_only=True) as d:
        assert d.execute('SELECT COUNT(*),SUM(close) FROM '+compactor._view_name(endpoint)).fetchone()==(9,28.)
    # A missing private physical receipt repairs precisely that segment. It
    # must neither manufacture a proof nor reopen all unchanged footers.
    c=sqlite3.connect(output/'_state/openbb_archive.sqlite3')
    selected=c.execute("SELECT segment_id,output_path FROM l1_compaction_segments WHERE status='success' ORDER BY segment_id LIMIT 1").fetchone()
    c.execute('DELETE FROM l1_derivative_metadata_proofs_v1 WHERE segment_id=?',(selected[0],))
    c.execute('DELETE FROM l1_segment_view_receipts_v1 WHERE segment_id=?',(selected[0],));c.commit();c.close()
    old.add(selected[1]);opens.clear();stats.clear()
    _publish_tasks(output,['one-more'],endpoint=endpoint)
    assert compactor.run(args)==0
    assert opens==[selected[1]] and set(stats)=={selected[1]}
    with duckdb.connect(str(output/'openbb_l1.duckdb'),read_only=True) as d:
        assert d.execute('SELECT COUNT(*),SUM(close) FROM '+compactor._view_name(endpoint)).fetchone()==(10,28.)


def test_unchanged_sql_semantics_reuses_the_persisted_view_after_file_event(tmp_path,daemon,monkeypatch):
    import os
    from test_openbb_l1_compaction import _publish_tasks,_incremental_args
    from scripts import compact_openbb_l1 as compactor
    output=tmp_path/'data_openBB';endpoint=compactor.SCHEMA_GROUPED_ENDPOINT
    _publish_tasks(output,['a','b','c','d'],endpoint=endpoint)
    monkeypatch.chdir(tmp_path);monkeypatch.setenv('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET',str(daemon))
    args=[*_incremental_args(output),'--incremental-metadata-audit','--incremental-segment-events',
          '--incremental-view-publication','--schema-grouped-sec-views']
    assert compactor.run([*args,'--force-full-source-audit'])==0
    c=sqlite3.connect(output/'_state/openbb_archive.sqlite3')
    path=Path(c.execute("SELECT output_path FROM l1_compaction_segments WHERE status='success' LIMIT 1").fetchone()[0]);c.close()
    before=(output/'openbb_l1.duckdb').stat()
    os.utime(path,None)
    def full_paths_forbidden(*a,**kw):raise AssertionError('unchanged SQL inputs must not enumerate all view paths')
    monkeypatch.setattr(compactor,'_active_segment_paths',full_paths_forbidden)
    assert compactor.run(args)==0
    attempt=json.loads((output/'_state/l1_compaction_attempt_latest.json').read_bytes())
    assert attempt['view_endpoint_actions'][endpoint]=='reused_incremental_sql_inputs'
    assert attempt['derivative_metadata_audit']['footer_open_attempts']==1
    assert (output/'openbb_l1.duckdb').stat().st_ino==before.st_ino
    with duckdb.connect(str(output/'openbb_l1.duckdb'),read_only=True) as d:
        assert d.execute('SELECT COUNT(*),SUM(close) FROM '+compactor._view_name(endpoint)).fetchone()==(4,6.)


def test_openbb_source_checkpoint_survives_other_consumers_pruning_the_journal(tmp_path,daemon,monkeypatch):
    import os
    from test_openbb_l1_compaction import _publish_tasks,_incremental_args
    from scripts import compact_openbb_l1 as compactor
    from stockagent.live.source_event_index import SourceFrame
    from stockagent.live.source_event_consumers import acknowledge,REQUIRED
    output=tmp_path/'data_openBB';_publish_tasks(output,['a','b','c','d'])
    monkeypatch.chdir(tmp_path);monkeypatch.setenv('STOCKAGENT_MONITOR_SOURCE_EVENTS_SOCKET',str(daemon))
    args=[*_incremental_args(output),'--incremental-metadata-audit','--incremental-segment-events','--incremental-view-publication']
    assert compactor.run([*args,'--force-full-source-audit'])==0
    c=sqlite3.connect(output/'_state/openbb_archive.sqlite3')
    path=Path(c.execute("SELECT output_path FROM l1_compaction_segments WHERE status='success' LIMIT 1").fetchone()[0]);c.close()
    # An auxiliary file changes and the three Monitor owners commit first.
    # OpenBB's old global cursor is no longer usable after their pruning.
    os.utime(path,None)
    with SourceFrame.live(tmp_path,daemon) as frame:
        ack=acknowledge(frame,REQUIRED)
        assert ack['state']=='acknowledged' and ack['pruned_events']>0
    assert compactor.run(args)==0
    receipt=json.loads((output/'_state/l1_compaction_latest.json').read_bytes())
    cost=receipt['derivative_metadata_audit']
    assert cost['footer_open_attempts']==1
    assert cost['segment_events']['segments_selected']==1
