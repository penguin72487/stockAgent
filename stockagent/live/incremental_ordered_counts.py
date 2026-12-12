"""Authenticated ordered reference counts with sparse deterministic updates.

The checkpoint binds a treap root, extrema, cardinality and integer sum. Child
summaries are part of each node hash; removing the last copy of a minimum does
not require an unauthenticated SQL MIN or a full key census. The caller owns
the transaction and durable checkpoint. Counts use Python integers throughout.
"""
from __future__ import annotations

import hashlib
import json


ABI='authenticated-ordered-counts-v1'


class OrderedProofError(ValueError):
    pass


def install(connection):
    connection.execute('''CREATE TABLE IF NOT EXISTS incremental_ordered_nodes(
        namespace TEXT NOT NULL,key TEXT NOT NULL,body BLOB NOT NULL,
        PRIMARY KEY(namespace,key)) WITHOUT ROWID''')


def _encode(value):
    return json.dumps(value,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def _summary(value):
    return (value is None or type(value) is list and len(value)==6
        and all(type(value[i]) is str for i in (0,1,3,4))
        and len(value[1])==64 and all(c in '0123456789abcdef' for c in value[1])
        and type(value[2]) is int and type(value[5]) is int
        and 0<value[2]<=value[5] and value[3]<=value[0]<=value[4])


class OrderedCounts:
    def __init__(self,connection,namespace,*,root=None):
        if type(namespace) is not str or not _summary(root):raise OrderedProofError('invalid ordered checkpoint')
        self.connection,self.namespace,self.root=connection,namespace,root
        self.cache,self.dirty,self.deleted={},{},set()
        self.metrics=dict(nodes_read=0,nodes_written=0,nodes_deleted=0)

    @staticmethod
    def _priority(key):
        return hashlib.sha256(key.encode()).digest(),key

    def _digest(self,body):
        return hashlib.sha256(ABI.encode()+_encode(self.namespace)+body).hexdigest()

    def _load(self,summary):
        if summary is None:return None
        key=summary[0]
        if key in self.cache:
            prior,node=self.cache[key]
            if prior!=summary:raise OrderedProofError('ordered cached path changed')
            return node
        row=self.connection.execute('SELECT body FROM incremental_ordered_nodes WHERE namespace=? AND key=?',
                                    (self.namespace,key)).fetchone()
        self.metrics['nodes_read']+=1
        try:
            if row is None or type(row[0]) is not bytes or self._digest(row[0])!=summary[1]:raise ValueError('node hash')
            node=json.loads(row[0])
            if (type(node) is not list or len(node)!=4 or node[0]!=key or type(node[1]) is not int
                    or node[1]<=0 or not _summary(node[2]) or not _summary(node[3])):raise ValueError('node shape')
            left,right=node[2:]
            if left is not None and (left[4]>=key or self._priority(left[0])<self._priority(key)):raise ValueError('left order')
            if right is not None and (right[3]<=key or self._priority(right[0])<self._priority(key)):raise ValueError('right order')
            expected=[key,summary[1],1+(left[2] if left else 0)+(right[2] if right else 0),
                      left[3] if left else key,right[4] if right else key,
                      node[1]+(left[5] if left else 0)+(right[5] if right else 0)]
            if expected!=summary:raise ValueError('node aggregate')
        except (ValueError,TypeError,KeyError,IndexError,UnicodeError) as error:
            raise OrderedProofError('ordered node missing or corrupt') from error
        self.cache[key]=(summary,node)
        return node

    def _store(self,key,n,left,right):
        node=[key,n,left,right];body=_encode(node)
        summary=[key,self._digest(body),1+(left[2] if left else 0)+(right[2] if right else 0),
                 left[3] if left else key,right[4] if right else key,
                 n+(left[5] if left else 0)+(right[5] if right else 0)]
        self.cache[key]=(summary,node);self.dirty[key]=body;self.deleted.discard(key)
        return summary

    def _merge(self,left,right):
        if left is None:return right
        if right is None:return left
        if self._priority(left[0])<self._priority(right[0]):
            key,n,a,b=self._load(left)
            return self._store(key,n,a,self._merge(b,right))
        key,n,a,b=self._load(right)
        return self._store(key,n,self._merge(left,a),b)

    def _change(self,root,key,delta):
        if root is None:
            if delta<0:raise OrderedProofError('negative ordered count')
            return self._store(key,delta,None,None)
        name,n,left,right=self._load(root)
        if key==name:
            value=n+delta
            if value<0:raise OrderedProofError('negative ordered count')
            if value:return self._store(name,value,left,right)
            self.deleted.add(name);self.dirty.pop(name,None);self.cache.pop(name,None)
            return self._merge(left,right)
        if key<name:
            left=self._change(left,key,delta)
            if left is not None and self._priority(left[0])<self._priority(name):
                a,b,c,d=self._load(left)
                return self._store(a,b,c,self._store(name,n,d,right))
        else:
            right=self._change(right,key,delta)
            if right is not None and self._priority(right[0])<self._priority(name):
                a,b,c,d=self._load(right)
                return self._store(a,b,self._store(name,n,left,c),d)
        return self._store(name,n,left,right)

    def add_many(self,deltas):
        if any(type(k) is not str or type(n) is not int for k,n in deltas.items()):
            raise OrderedProofError('invalid ordered delta')
        for key,delta in sorted(deltas.items()):
            if delta:self.root=self._change(self.root,key,delta)
        self.connection.executemany('DELETE FROM incremental_ordered_nodes WHERE namespace=? AND key=?',
                                    ((self.namespace,k) for k in self.deleted))
        self.connection.executemany('INSERT INTO incremental_ordered_nodes VALUES(?,?,?) '
            'ON CONFLICT(namespace,key) DO UPDATE SET body=excluded.body',
            ((self.namespace,k,body) for k,body in self.dirty.items()))
        self.metrics['nodes_written']+=len(self.dirty);self.metrics['nodes_deleted']+=len(self.deleted)
        self.dirty.clear();self.deleted.clear()

    def get_many(self,keys):
        result={}
        for key in keys:
            node=self.root
            while node is not None:
                name,n,left,right=self._load(node)
                if key==name:result[key]=n;break
                node=left if key<name else right
            else:result[key]=0
        return result

    def seed_sorted(self,rows):
        """Build the identical Cartesian treap in one sorted streaming pass.

        A popped right-spine node is final: future larger keys cannot change
        its children. Hash/store it once rather than repeatedly rotating and
        re-encoding its ancestors. The caller still owns atomic publication.
        """
        if self.root is not None or self.connection.execute(
                'SELECT 1 FROM incremental_ordered_nodes WHERE namespace=? LIMIT 1',(self.namespace,)).fetchone():
            raise OrderedProofError('bulk ordered seed requires an empty namespace')
        stack=[];pending=[];previous=None
        def finish(frame,right):
            key,n,priority,left=frame
            body=_encode([key,n,left,right])
            summary=[key,self._digest(body),1+(left[2] if left else 0)+(right[2] if right else 0),
                     left[3] if left else key,right[4] if right else key,
                     n+(left[5] if left else 0)+(right[5] if right else 0)]
            pending.append((self.namespace,key,body));self.metrics['nodes_written']+=1
            if len(pending)>=512:
                self.connection.executemany('INSERT INTO incremental_ordered_nodes VALUES(?,?,?)',pending);pending.clear()
            return summary
        for key,n in rows:
            if type(key) is not str or type(n) is not int or n<=0 or previous is not None and key<=previous:
                raise OrderedProofError('invalid sorted ordered seed')
            previous=key;priority=self._priority(key);left=None
            while stack and stack[-1][2]>priority:left=finish(stack.pop(),left)
            stack.append((key,n,priority,left))
        root=None
        while stack:root=finish(stack.pop(),root)
        self.connection.executemany('INSERT INTO incremental_ordered_nodes VALUES(?,?,?)',pending)
        self.root=root;self.cache.clear()

    @property
    def size(self):return self.root[2] if self.root else 0
    @property
    def total(self):return self.root[5] if self.root else 0
    @property
    def minimum(self):
        self._load(self.root)
        return self.root[3] if self.root else None
    @property
    def maximum(self):
        self._load(self.root)
        return self.root[4] if self.root else None
