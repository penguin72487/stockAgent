"""Owned SQLite cache maps with delta writes and a small atomic descriptor.

The canonical caller retains its existing flock. Large namespaces are lazy;
normal publication never materializes or encodes the complete cache. Explicit
offline snapshots retain the actual descriptor hash separately from the body.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat

from downloader.artifact_io import atomic_write_bytes
from stockagent import private_json


FORMAT='incremental-kv-cache-v1'
APPLICATION_ID=0x53414B56
_MISSING=object()
_DELETED=object()


class CacheProofUnavailable(ValueError):
    pass


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(body):return hashlib.sha256(body).hexdigest()
def _path(path):return path.with_name('.'+path.name+'.sqlite3')
def _signature(info):return [info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns]


def _regular(path):
    info=path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022:
        raise CacheProofUnavailable('untrusted cache file')
    return info


def _value_digest(namespace,key,body):
    return _sha(_encode([namespace,key])+body)


class CacheMap(dict):
    """dict-compatible view for existing guarded cache consumers."""
    def __init__(self,store,namespace,base=None):
        self.store,self.namespace,self.base=store,namespace,base
        self.memo,self.digests,self.missing={},{},set()
        self.dirty={}
        self.size=len(base) if base is not None else store.counts[namespace]

    def fork(self):return CacheMap(self.store,self.namespace,self)

    def __getitem__(self,key):
        if key in self.memo:return self.memo[key]
        if key in self.missing:raise KeyError(key)
        if self.base is not None:
            try:value=self.base[key]
            except KeyError:self.missing.add(key);raise
            self.memo[key],self.digests[key]=value,self.base.digests[key]
            return value
        row=self.store.connection.execute('SELECT body,sha256 FROM cache_values WHERE namespace=? AND key=?',
                                          (self.namespace,key)).fetchone()
        if row is None:self.missing.add(key);raise KeyError(key)
        if type(row[0]) is not bytes or _value_digest(self.namespace,key,row[0])!=row[1]:
            raise CacheProofUnavailable('cache value checksum mismatch')
        value=private_json.loads(row[0]);self.store.metrics['values_read']+=1
        self.memo[key],self.digests[key]=value,row[1]
        return value

    def get(self,key,default=None):
        try:return self[key]
        except KeyError:return default

    def __contains__(self,key):
        try:self[key];return True
        except KeyError:return False

    def __setitem__(self,key,value):
        if type(key) is not str:raise CacheProofUnavailable('cache keys must be text')
        old=self.get(key,_MISSING)
        if old is value:return
        body=_encode(value);digest=_value_digest(self.namespace,key,body)
        if old is not _MISSING and self.digests[key]==digest:return
        if old is _MISSING:self.size+=1
        self.memo[key],self.digests[key]=value,digest;self.missing.discard(key)
        self.dirty[key]=(body,digest)

    def __delitem__(self,key):
        self[key]
        self.memo.pop(key,None);self.digests.pop(key,None);self.missing.add(key)
        self.size-=1;self.dirty[key]=_DELETED

    def __iter__(self):
        rows=self.store.connection.execute('SELECT key FROM cache_values WHERE namespace=? ORDER BY key',(self.namespace,))
        names={r[0] for r in rows}
        if len(names)!=self.store.counts[self.namespace]:raise CacheProofUnavailable('cache namespace membership mismatch')
        for key,value in self.pending().items():
            if value is _DELETED:names.discard(key)
            else:names.add(key)
        if len(names)!=self.size:raise CacheProofUnavailable('cache staged membership mismatch')
        return iter(sorted(names))

    def __len__(self):return self.size
    def keys(self):return [key for key in self]
    def items(self):return ((key,self[key]) for key in self)
    def values(self):return (self[key] for key in self)
    def copy(self):return dict(self.items())

    def pending(self):
        changes=self.base.pending() if self.base is not None else {}
        changes.update(self.dirty)
        return changes


class IncrementalCache:
    def __init__(self,path,namespaces,*,readonly=False):
        self.path=Path(path);self.namespaces=tuple(namespaces);self.readonly=readonly
        self.metrics=dict(values_read=0,values_written=0)
        self.imported={}
        self.path.parent.mkdir(parents=True,exist_ok=True)
        database=_path(self.path);fresh=not database.exists()
        if fresh and readonly:raise CacheProofUnavailable('cache database missing')
        if fresh:
            fd=os.open(database,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600);os.close(fd)
        _regular(database)
        self.connection=sqlite3.connect(database.absolute().as_uri()+'?mode=ro' if readonly else database,uri=readonly,timeout=30.)
        self.published=False
        try:
            if not readonly:self.connection.execute('PRAGMA synchronous=FULL')
            self.connection.execute('BEGIN' if readonly else 'BEGIN IMMEDIATE')
            if fresh:
                self.connection.execute(f'PRAGMA application_id={APPLICATION_ID}')
                self.connection.execute('PRAGMA user_version=1')
                self.connection.execute('CREATE TABLE head(id INTEGER PRIMARY KEY,body BLOB NOT NULL,sha256 TEXT NOT NULL)')
                self.connection.execute('CREATE TABLE cache_values(namespace TEXT NOT NULL,key TEXT NOT NULL,body BLOB NOT NULL,sha256 TEXT NOT NULL,PRIMARY KEY(namespace,key)) WITHOUT ROWID')
            elif (self.connection.execute('PRAGMA application_id').fetchone()[0]!=APPLICATION_ID
                    or self.connection.execute('PRAGMA user_version').fetchone()[0]!=1):
                raise CacheProofUnavailable('unknown cache database')
            row=self.connection.execute('SELECT body,sha256 FROM head WHERE id=1').fetchone()
            if row is not None and _sha(row[0])!=row[1]:raise CacheProofUnavailable('cache checkpoint corrupt')
            if not fresh and row is None:raise CacheProofUnavailable('incomplete initial cache enrollment')
            self.head=private_json.loads(row[0]) if row else dict(generation=0,header={'version':1},counts={n:0 for n in namespaces},legacy_sha256=None)
            if set(self.head['counts'])!=set(namespaces):raise CacheProofUnavailable('cache namespace contract changed')
            self.counts=dict(self.head['counts']);self.head_digest=row[1] if row else None
            self._starting_changes=self.connection.total_changes
            if self.path.exists():
                _regular(self.path)
                with self.path.open('rb') as stream:prefix=stream.read(160)
                if FORMAT.encode() not in prefix:
                    source=self.path.read_bytes();digest=_sha(source)
                    if not fresh and digest!=self.head['legacy_sha256']:
                        raise CacheProofUnavailable('legacy cache advanced outside its SQL owner')
                    if fresh:
                        legacy=private_json.loads(source)
                        self.head['header']={k:v for k,v in legacy.items() if k not in namespaces}
                        self.head['legacy_sha256']=digest
                        for name in namespaces:
                            mapping=CacheMap(self,name)
                            for key,value in legacy.get(name,{}).items():mapping[key]=value
                            self.imported[name]=mapping
                elif readonly:
                    descriptor=json.loads(self.path.read_bytes())
                    if descriptor.get('generation')!=self.head['generation'] or descriptor.get('generation_sha256')!=self.head_digest:
                        raise CacheProofUnavailable('cache descriptor generation differs')
        except BaseException:
            self.connection.rollback();self.connection.close();raise

    def __enter__(self):return self
    def __exit__(self,*args):
        self.connection.rollback();self.connection.close()

    def read(self):
        return {**self.head['header'],**{name:(self.imported[name].fork() if name in self.imported else CacheMap(self,name)) for name in self.namespaces}}

    def publish(self,current):
        if self.readonly:raise CacheProofUnavailable('read-only cache')
        for name in self.namespaces:
            value=current.get(name,{})
            if isinstance(value,CacheMap) and value.store is self and value.namespace==name:mapping=value
            else:
                mapping=self.read()[name]
                # Plain maps are explicit initial/replacement payloads.
                incoming=set(value)
                for key in set(mapping)-incoming:del mapping[key]
                for key,item in value.items():mapping[key]=item
            for key,item in mapping.pending().items():
                if item is _DELETED:
                    self.connection.execute('DELETE FROM cache_values WHERE namespace=? AND key=?',(name,key))
                else:
                    self.connection.execute('INSERT INTO cache_values VALUES(?,?,?,?) '
                        'ON CONFLICT(namespace,key) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(name,key,*item))
                self.metrics['values_written']+=1
            self.counts[name]=len(mapping)
        header={k:v for k,v in current.items() if k not in self.namespaces}
        changed=(self.head_digest is None or self.connection.total_changes!=self._starting_changes
                 or header!=self.head['header'] or self.counts!=self.head['counts'])
        if changed:
            self.head={**self.head,'generation':self.head['generation']+1,'header':header,'counts':dict(self.counts)}
            body=_encode(self.head);self.head_digest=_sha(body)
            self.connection.execute('INSERT INTO head VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(body,self.head_digest))
        self.connection.commit()
        self.activate()
        self.published=True

    def activate(self):
        descriptor=dict(format=FORMAT,version=1,generation=self.head['generation'],generation_sha256=self.head_digest,
                        namespaces=list(self.namespaces))
        atomic_write_bytes(self.path,_encode(descriptor)+b'\n',durable=True)


@dataclass(frozen=True)
class CacheSnapshot:
    body:bytes
    source_signature:list[int]
    source_sha256:str
    representation:str


def read_cache_snapshot(path):
    path=Path(path);before=_signature(_regular(path));source=path.read_bytes()
    if _signature(_regular(path))!=before:raise CacheProofUnavailable('cache source changed during read')
    body=source;representation='legacy_json'
    if FORMAT.encode() in source[:160]:
        descriptor=json.loads(source)
        with IncrementalCache(path,descriptor['namespaces'],readonly=True) as cache:
            value=cache.read()
            body=_encode({k:(dict(v.items()) if isinstance(v,CacheMap) else v) for k,v in value.items()})+b'\n'
        representation=FORMAT
    if _signature(_regular(path))!=before:raise CacheProofUnavailable('cache source changed during materialization')
    return CacheSnapshot(body,before,_sha(source),representation)
