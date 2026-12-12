"""Commit receipts for source-event consumers and prune their common prefix.

Only this private projection is written. Nonblocking ack failures retain the
journal and never turn into a scan, a stalled provider or a lost event.
"""
import hashlib
import os
from pathlib import Path
import sqlite3
import stat

from stockagent import private_json

REQUIRED=('record','features','dates')
APPLICATION_ID=0x53415345


def acknowledged_floor(frame):
    """The verified retention boundary of a pinned, current source frame."""
    rows = frame.connection.execute(
        'SELECT name,epoch,seq FROM source_cursors WHERE name IN (?,?,?)', REQUIRED,
    ).fetchall()
    if not rows:
        return 0
    if len(rows) != len(REQUIRED) or any(
        epoch != frame.head['epoch'] or type(sequence) is not int
        or not 0 <= sequence <= frame.head['sequence']
        for _, epoch, sequence in rows
    ):
        raise ValueError('source consumer cursor corrupt')
    return min(sequence for _, _, sequence in rows)


def acknowledge_connection(c,epoch,seq,names):
    names=tuple(names)
    if any(name not in REQUIRED for name in names):raise ValueError('unknown source event consumer')
    if type(epoch) is not str or type(seq) is not int or seq<0:raise ValueError('invalid source ACK cursor')
    result={'state':'retained','consumers':list(names),'pruned_events':0}
    if c.execute('PRAGMA application_id').fetchone()[0]!=APPLICATION_ID:raise ValueError('source index owner differs')
    row=c.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
    if row is None or hashlib.sha256(row[0]).hexdigest()!=row[1]:raise ValueError('source checkpoint corrupt')
    head=private_json.loads(row[0])
    if head['epoch']!=epoch or not head['valid'] or seq>head['sequence']:
        result['reason']='source epoch advanced or invalid';return result
    c.executemany('INSERT OR IGNORE INTO source_cursors VALUES(?,?,0)',((name,epoch) for name in REQUIRED))
    rows=dict((name,(ep,n)) for name,ep,n in c.execute('SELECT name,epoch,seq FROM source_cursors'))
    if any(rows[name][0]!=epoch or type(rows[name][1]) is not int or not 0<=rows[name][1]<=head['sequence'] for name in REQUIRED):
        raise ValueError('source consumer cursor corrupt')
    for name in names:c.execute('UPDATE source_cursors SET seq=MAX(seq,?) WHERE name=? AND epoch=?',(seq,name,epoch))
    cutoff=min(row[0] for row in c.execute('SELECT seq FROM source_cursors WHERE epoch=? AND name IN (?,?,?)',(epoch,*REQUIRED)))
    result['pruned_events']=c.execute('DELETE FROM source_events WHERE seq<=?',(cutoff,)).rowcount
    result.update(state='acknowledged',cutoff_seq=cutoff,sequence=seq)
    return result


def acknowledge(frame,names):
    names=tuple(names)
    if any(name not in REQUIRED for name in names):raise ValueError('unknown source event consumer')
    endpoint=getattr(frame,'socket_path',None)
    if endpoint:
        from stockagent.live.source_event_index import SourceFrame
        try:
            return SourceFrame.request(frame.head['repository'],endpoint,dict(op='ack',epoch=frame.head['epoch'],
                sequence=frame.head['sequence'],consumers=list(names)))['ack']
        except (OSError,ValueError,KeyError) as error:
            return dict(state='retained',consumers=list(names),pruned_events=0,reason=str(error))
    database=next(row[2] for row in frame.connection.execute('PRAGMA database_list') if row[1]=='main')
    path=Path(database);info=path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022:
        raise ValueError('untrusted source event database')
    result={'state':'retained','consumers':list(names),'pruned_events':0}
    c=sqlite3.connect(path.absolute().as_uri()+'?mode=rw',uri=True,timeout=0.)
    try:
        c.execute('BEGIN IMMEDIATE')
        result=acknowledge_connection(c,frame.head['epoch'],frame.head['sequence'],names)
        c.commit()
    except sqlite3.OperationalError as error:
        result['reason']=str(error)
    finally:c.rollback();c.close()
    return result
