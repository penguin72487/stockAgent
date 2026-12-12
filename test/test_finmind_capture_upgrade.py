import sqlite3

import pytest

from downloader import finmind_monitor_contributions as capture
from test_finmind_monitor_contributions import source, insert, oracle


def test_known_capture_upgrade_preserves_live_cursor_and_pk_move(tmp_path):
    path = tmp_path/'queue.sqlite3'
    c = source(path)
    with c:
        for name, in c.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name='tasks'").fetchall():
            c.execute('DROP TRIGGER '+name)
        for sql in capture.LEGACY_TRIGGERS.values():c.execute(sql)
    insert(c)
    private = sqlite3.connect(':memory:')
    old = capture.QueueContributions(private,'sponsor',path,allowed={'D','E'},daily={'D'},root=tmp_path)
    assert old.update() == oracle(c); private.commit()
    head = dict(old.head)
    before = capture._source_state(c)
    with c:result = capture.upgrade_journal(c)
    assert result['task_rows_written'] == 0
    after = capture._source_state(c)
    assert all(before[key] == after[key] for key in ['epoch','cutoff','token','contract'])
    assert capture._schema_continuous(head['source'],dict(after,identity=head['source']['identity']))
    c.execute("UPDATE tasks SET rows=7 WHERE data_id='a'");c.commit()
    new = capture.QueueContributions(private,'sponsor',path,allowed={'D','E'},daily={'D'},root=tmp_path)
    assert new.update() == oracle(c); private.commit()
    assert new.metrics['source_rows_read'] == 1
    c.execute("UPDATE tasks SET data_id='moved',dataset='E' WHERE data_id='a'");c.commit()
    moved = capture.QueueContributions(private,'sponsor',path,allowed={'D','E'},daily={'D'},root=tmp_path)
    assert moved.update() == oracle(c); private.commit()
    assert moved.metrics['journal_rows'] == 2
    sequence = c.execute(f'SELECT seq FROM {capture.META}').fetchone()[0]
    c.execute("UPDATE tasks SET rows=rows WHERE data_id='moved'");c.commit()
    assert c.execute(f'SELECT seq FROM {capture.META}').fetchone()[0] == sequence


def test_capture_upgrade_never_accepts_unknown_hook_and_rolls_back(tmp_path):
    c = source(tmp_path/'queue.sqlite3')
    c.execute('DROP TRIGGER finmind_monitor_update_v1');c.commit()
    with pytest.raises(capture.QueueProofUnavailable,match='hook'):
        with c:capture.upgrade_journal(c)


def test_new_same_pk_update_computes_json_key_once(tmp_path):
    c = source(tmp_path/'queue.sqlite3');insert(c)
    rows = c.execute("EXPLAIN UPDATE tasks SET rows=3 WHERE dataset='D' AND data_id='a' AND partition='p'").fetchall()
    json_keys = [row for row in rows if row[1] == 'Function' and str(row[5]).startswith('json_array(')]
    assert len(json_keys) == 1
