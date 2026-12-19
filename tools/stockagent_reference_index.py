"""Derived positive reverse references. No missing entry ever grants deletion.

One revision per owner can be current. Keep earlier exact pins and the last
verified revision even when a source is missing, changing or incomplete.
Readers see either the old or the new feed through a single SQLite transaction.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

VERSION = 1
APP = 0x53415249
HEX = re.compile('[0-9a-f]{64}')
DDL = """
CREATE TABLE frames(
 id INTEGER PRIMARY KEY,scope TEXT NOT NULL,revision BLOB NOT NULL,reader BLOB NOT NULL,
 owner TEXT NOT NULL,role TEXT NOT NULL,evidence BLOB NOT NULL,quality TEXT NOT NULL,gaps TEXT NOT NULL,
 metrics TEXT NOT NULL,edge_count INTEGER NOT NULL,created_ns INTEGER NOT NULL,
 UNIQUE(scope,revision,reader));
CREATE TABLE subjects(
 id INTEGER PRIMARY KEY,source TEXT NOT NULL,proof BLOB NOT NULL,content BLOB UNIQUE NOT NULL);
CREATE TABLE uses(frame INTEGER NOT NULL REFERENCES frames(id),subject INTEGER NOT NULL REFERENCES subjects(id),
 PRIMARY KEY(frame,subject)) WITHOUT ROWID;
CREATE INDEX uses_back ON uses(subject,frame);
CREATE TABLE targets(subject INTEGER NOT NULL REFERENCES subjects(id),relation TEXT NOT NULL,
 kind TEXT NOT NULL,digest BLOB NOT NULL,bytes INTEGER NOT NULL,multiplicity INTEGER NOT NULL,
 PRIMARY KEY(subject,relation,kind,digest,bytes)) WITHOUT ROWID;
CREATE INDEX reverse_target ON targets(digest);
CREATE TABLE current(feed TEXT NOT NULL,scope TEXT NOT NULL,seen INTEGER REFERENCES frames(id),
 last_good INTEGER REFERENCES frames(id),PRIMARY KEY(feed,scope)) WITHOUT ROWID;
CREATE INDEX by_frame ON current(seen);
CREATE UNIQUE INDEX by_scope ON current(scope);
CREATE TABLE checkpoints(feed TEXT PRIMARY KEY,token BLOB NOT NULL,observed_ns INTEGER NOT NULL,
 descriptor_count INTEGER NOT NULL,missing INTEGER NOT NULL);
"""


def require(ok, reason='inconsistent reverse reference'):
    if not ok:
        raise ValueError(reason)


def digest(text):
    require(type(text) is str and HEX.fullmatch(text), 'invalid exact digest')
    return bytes.fromhex(text)


def label(text):
    require(type(text) is str and 0 < len(text) <= 2048 and text.isprintable())
    return text


def number(n):
    require(type(n) is int and 0 <= n < 1 << 63)
    return n


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def fingerprint(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def _check_path(path, create):
    require(path.is_absolute() and path.resolve()==path)
    parent = path.parent.lstat()
    require(parent.st_uid == os.getuid() and not parent.st_mode & 0o077, 'private index folder required')
    if path.exists():
        st = path.lstat()
        require(stat.S_ISREG(st.st_mode) and st.st_nlink==1 and st.st_uid==parent.st_uid and
                not st.st_mode & 0o077 and st.st_size>0, 'invalid index')
    else:
        require(create, 'missing index')
        os.close(os.open(path, os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW, 0o600))
        return True
    return False


@contextmanager
def index(path, *, write=False):
    path = Path(path)
    first = _check_path(path, write)
    mode = 'rw' if write else 'ro'
    with closing(sqlite3.connect(path.as_uri()+'?mode='+mode, uri=True, timeout=3, isolation_level=None)) as db:
        db.execute('PRAGMA trusted_schema=OFF')
        db.execute('PRAGMA foreign_keys=ON')
        if write:
            db.execute('PRAGMA synchronous=FULL')
            db.execute('PRAGMA cache_size=-32768')
            if first:
                db.executescript(f'BEGIN IMMEDIATE;{DDL}PRAGMA application_id={APP};PRAGMA user_version={VERSION};COMMIT;')
        else:
            db.execute('PRAGMA query_only=ON')
        require(db.execute('PRAGMA application_id').fetchone()==(APP,) and
                db.execute('PRAGMA user_version').fetchone()==(VERSION,), 'unsupported index')
        yield db


def _quality(batch):
    gaps = batch['gaps']
    q = batch['quality']
    require(isinstance(gaps,list) and all(label(s) for s in gaps))
    require(q in ('verified','partial') and bool(gaps)==(q=='partial'), 'incorrect gap flag')
    return q


def _subjects(db, frame, edges, counters):
    # Collapse repeated dependencies of many generations into one counted
    # edge. Identical sealed manifests shared by heads and pins are stored once.
    groups = defaultdict(Counter)
    for e in edges:
        h = e['sha256']
        digest(h)
        kind,sep,token = label(e['target']).partition(':')
        require(sep and kind and token==h)
        times = number(e.get('uses',1))
        require(times>0)
        groups[label(e['subject']),digest(e['evidence_sha256'])][
            label(e['relation']),kind,h,number(e['size'])] += times
    total=0
    for (src,proof), items in sorted(groups.items()):
        ordered = sorted(items.items())
        key = digest(fingerprint([src,proof.hex(),ordered]))
        row = db.execute('SELECT id FROM subjects WHERE content=?',(key,)).fetchone()
        if row is None:
            sid = db.execute('INSERT INTO subjects(source,proof,content) VALUES(?,?,?)',(src,proof,key)).lastrowid
            db.executemany('INSERT INTO targets VALUES(?,?,?,?,?,?)', (
                (sid,relation,kind,digest(h),size,number(n)) for (relation,kind,h,size),n in ordered))
            counters['new_targets']+=len(items)
        else:
            sid=row[0]
            counters['shared_targets']+=len(items)
        db.execute('INSERT INTO uses VALUES(?,?)',(frame,sid))
        total+=len(items)
    return total


def _descriptors(values):
    out = {}
    for item in values:
        name=label(item['scope'])
        require(name not in out,'repeated scope')
        _quality(item)
        label(item['role'])
        label(item['owner'])
        digest(item['revision'])
        digest(item['evidence'])
        out[name]=item
    return out


def refresh(db, feed, reader, discover, extract, *, confirm=None, validate=None):
    """Replace only this feed's pointer set. The callback confirms the same cut."""
    label(feed)
    program=digest(reader)
    counters=Counter()
    docs=_descriptors(discover())
    require(docs,'empty observation')
    token = fingerprint([reader, sorted((k,d['revision'],d['evidence'],d['quality'],d['gaps']) for k,d in docs.items())])
    db.execute('BEGIN IMMEDIATE')
    try:
        current={scope:(seen,good) for scope,seen,good in db.execute(
            'SELECT scope,seen,last_good FROM current WHERE feed=?',(feed,))}
        totals=Counter()
        for scope,d in sorted(docs.items()):
            evidence=digest(d['evidence'])
            rev=digest(d['revision'])
            row=db.execute('SELECT id,quality,evidence,owner,role,metrics,edge_count FROM frames '
                           'WHERE scope=? AND revision=? AND reader=?',(scope,rev,program)).fetchone()
            if row is not None:
                frame,q,old,owner,role,meta,n=row
                require((old,owner,role)==(evidence,d['owner'],d['role']) and
                        not(q=='verified' and d['quality']!='verified'),'revision drift')
                metrics=json.loads(meta)
                counters['reused']+=1
            else:
                b=extract(d)
                require(b['scope']==scope and b['revision']==d['revision'],'unstable source')
                q=_quality(b)
                require(not(q=='verified' and d['quality']!='verified'))
                require('revision_changed' not in b['gaps'],'source changed while extracting')
                metrics=b.get('metrics',{})
                require(all(label(k) and number(v)>=0 for k,v in metrics.items()))
                frame=db.execute('INSERT INTO frames(scope,revision,reader,owner,role,evidence,quality,gaps,metrics,edge_count,created_ns) '
                    'VALUES(?,?,?,?,?,?,?,?,?,0,?)',(scope,rev,program,d['owner'],d['role'],evidence,q,encode(b['gaps']),
                    encode(metrics),time.time_ns())).lastrowid
                n=_subjects(db,frame,b['edges'],counters)
                require(q!='verified' or n>0,'no positive evidence')
                db.execute('UPDATE frames SET edge_count=? WHERE id=?',(n,frame))
                counters['extracted']+=1
            prev=current.get(scope,(None,None))
            good=frame if q=='verified' else prev[1]
            if (frame,good)!=prev:
                db.execute('INSERT INTO current VALUES(?,?,?,?) ON CONFLICT(feed,scope) DO UPDATE SET seen=excluded.seen,last_good=excluded.last_good',(feed,scope,frame,good))
            totals.update(metrics)
            counters['edges']+=n
            counters[q]+=1
        missing=current.keys()-docs.keys()
        for key in missing:
            if current[key][0] is not None:
                db.execute('UPDATE current SET seen=NULL WHERE feed=? AND scope=?',(feed,key))
        if confirm is None:
            require(docs==_descriptors(discover()),'observation changed')
        else:
            require(confirm(docs),'observation changed')
        if validate is not None:validate(totals)
        previous=db.execute('SELECT token FROM checkpoints WHERE feed=?',(feed,)).fetchone()
        if previous!=(digest(token),):
            db.execute('INSERT OR REPLACE INTO checkpoints VALUES(?,?,?,?,?)',
                       (feed,digest(token),time.time_ns(),len(docs),len(missing)))
        db.commit()
    except BaseException:
        db.rollback()
        raise
    return dict(feed=feed, token=token, counts=dict(counters), metrics=dict(totals),
                scopes=len(docs),missing=len(missing),retirement_authority=False)


def lookup(db, sha256, *, include_history=True):
    """Report a positive reference and its proof. Empty means unknown."""
    rows = db.execute("""SELECT f.scope,f.revision,f.role,f.quality,s.source,s.proof,
            t.relation,t.kind,t.bytes,t.multiplicity, c.seen=f.id,c.last_good=f.id
        FROM targets t INDEXED BY reverse_target JOIN subjects s ON s.id=t.subject
        JOIN uses u INDEXED BY uses_back ON u.subject=s.id JOIN frames f ON f.id=u.frame
        LEFT JOIN current c ON c.scope=f.scope AND (c.seen=f.id OR c.last_good=f.id)
        WHERE t.digest=?""",(digest(sha256),))
    return [dict(scope=scope,revision=rev.hex(),role=role,quality=q,subject=src,evidence_sha256=proof.hex(),
                 relation=relation,target=kind+':'+sha256,size=size,uses=n,observed=bool(seen),last_good=bool(good))
            for scope,rev,role,q,src,proof,relation,kind,size,n,seen,good in rows if include_history or seen or good]
