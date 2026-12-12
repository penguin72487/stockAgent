"""Exact incremental date unions with authenticated member/reference state."""
from collections import Counter
import hashlib
import json

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,ProofError,install


class DateProofUnavailable(ValueError):
    pass


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(body):return hashlib.sha256(body).hexdigest()
def _member_digest(n,key,state):return _sha(_encode([n,key,state]))


def _date_deltas(bit_deltas,decode):
    """Bit-sliced exact weighted counters, parallel over every calendar day.

    Each Python bigint bitwise operation handles a whole date set in native
    code. Decode positions only where the final positive/negative counts
    differ, rather than once per member/date occurrence. Arbitrary-size
    multiplicities retain Python integer semantics.
    """
    positive=[];negative=[];decoded=0
    for bitmap,n in bit_deltas.items():
        if not n:continue
        bits=decode(bitmap);decoded+=1
        planes=positive if n>0 else negative;weight=abs(n)
        while weight:
            part=weight&-weight;level=part.bit_length()-1;weight^=part;carry=bits
            while carry:
                while len(planes)<=level:planes.append(0)
                old=planes[level];planes[level]=old^carry;carry&=old;level+=1
    changed=0
    for level in range(max(len(positive),len(negative))):
        changed|=(positive[level] if level<len(positive) else 0)^(negative[level] if level<len(negative) else 0)
    length=(changed.bit_length()+7)//8
    # Planes may extend beyond changed positions whose counts cancelled.
    def bytes_for(planes):
        mask=(1<<(8*length))-1
        return [(plane&mask).to_bytes(length,'little') for plane in planes]
    pos,neg=bytes_for(positive),bytes_for(negative);result={}
    while changed:
        bit=changed&-changed;day=bit.bit_length()-1;changed^=bit
        byte,offset=divmod(day,8)
        a=sum(((plane[byte]>>offset)&1)<<level for level,plane in enumerate(pos))
        b=sum(((plane[byte]>>offset)&1)<<level for level,plane in enumerate(neg))
        result[day]=a-b
    return result,decoded


def _normalized(entry):
    if entry is None:return ['pending',None,0,0]
    if 'error' in entry:return ['invalid',None,0,0]
    if (type(entry.get('bitmap')) is not str or not isinstance(entry.get('count'),int)
            or not isinstance(entry.get('null_dates'),int) or entry['count']<0 or entry['null_dates']<0):
        raise DateProofUnavailable('invalid date contribution')
    return ['ready',entry['bitmap'],int(entry['count']),int(entry['null_dates'])]


class DateGroupIndex:
    def __init__(self,connection):
        self.connection=connection
        install(connection)
        for sql in (
            'CREATE TABLE IF NOT EXISTS date_group_heads(group_id TEXT PRIMARY KEY,body BLOB NOT NULL,sha256 TEXT NOT NULL) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS date_members(group_id TEXT NOT NULL,path TEXT NOT NULL,multiplicity TEXT NOT NULL,contribution TEXT NOT NULL,state TEXT NOT NULL,PRIMARY KEY(group_id,path)) WITHOUT ROWID',
            'CREATE INDEX IF NOT EXISTS date_members_contribution ON date_members(contribution)',
            "CREATE INDEX IF NOT EXISTS date_members_pending ON date_members(group_id,path) WHERE state='pending'",
            'CREATE TABLE IF NOT EXISTS date_contributions(key TEXT PRIMARY KEY,body BLOB NOT NULL) WITHOUT ROWID',
            'CREATE TABLE IF NOT EXISTS date_references(group_id TEXT NOT NULL,day INTEGER NOT NULL,value TEXT NOT NULL,PRIMARY KEY(group_id,day)) WITHOUT ROWID',
        ):connection.execute(sql)
        self.metrics={}

    def head(self,group):
        row=self.connection.execute('SELECT body,sha256 FROM date_group_heads WHERE group_id=?',(group,)).fetchone()
        if row is None:return None
        if _sha(_encode(group)+row[0])!=row[1]:raise DateProofUnavailable('date group checkpoint corrupt')
        return private_json.loads(row[0])

    def lookup(self,group,input_root,policy,*,allow_pending=False):
        head=self.head(group)
        if (input_root is None or head is None or head['input_root']!=input_root or head['policy']!=policy
                or (head['pending'] and not allow_pending)):
            return None
        return dict(head['result'])

    def pending_paths(self,group):
        head=self.head(group)
        if head is None:return []
        rows=self.connection.execute("SELECT path,multiplicity,contribution,state FROM date_members WHERE group_id=? AND state='pending'",(group,)).fetchall()
        proof=ProofMap(self.connection,'date.members:'+group,root=head['members'][0],size=head['members'][1])
        expected=proof.get_many([r[0] for r in rows]);total=0
        for path,n,key,state in rows:
            if _member_digest(int(n),key,state)!=expected[path]:raise DateProofUnavailable('pending date member corrupt')
            total+=int(n)
        if total!=head['pending']:raise DateProofUnavailable('pending date member coverage lost')
        return [r[0] for r in rows]

    def advance(self,group,cursor):
        head=self.head(group)
        if head is None:raise DateProofUnavailable('date group has no checkpoint')
        if head.get('cursor')==cursor:return
        head['cursor']=cursor;body=_encode(head)
        self.connection.execute('UPDATE date_group_heads SET body=?,sha256=? WHERE group_id=?',
                                (body,_sha(_encode(group)+body),group))

    def _reset(self,group):
        for table in ('date_members','date_references','date_group_heads'):
            self.connection.execute(f'DELETE FROM {table} WHERE group_id=?',(group,))
        ProofMap.retire(self.connection,'date.members:'+group)
        ProofMap.retire(self.connection,'date.refs:'+group)

    def update(self,group,members,*,input_root,policy,complete=False,cursor=None,repair=False):
        self.metrics=dict(members_read=0,members_changed=0,bitmaps_decoded=0,date_rows_updated=0,repaired_groups=int(repair))
        self.connection.execute('SAVEPOINT date_group_update')
        try:
            if repair:self._reset(group)
            result=self._update(group,members,input_root=input_root,policy=policy,complete=complete,cursor=cursor)
            self.connection.execute('RELEASE date_group_update')
            return result
        except BaseException as error:
            self.connection.execute('ROLLBACK TO date_group_update');self.connection.execute('RELEASE date_group_update')
            if isinstance(error,ProofError):raise DateProofUnavailable(str(error)) from error
            raise

    def _update(self,group,members,*,input_root,policy,complete,cursor):
        from stockagent.live.bar_inventory import _decode,_encode as encode_bits,_EPOCH
        from datetime import date
        head=self.head(group)
        if head is None and not complete:raise DateProofUnavailable('date group has no membership baseline')
        if head is not None and head['policy']!=policy:
            if not complete:raise DateProofUnavailable('date policy changed without complete affected-group inputs')
            self._reset(group);head=None
        if head is None:
            head=dict(policy=policy,input_root=None,members=None,refs=None,bitmap=encode_bits(0),
                      files=0,known=0,pending=0,invalid=0,nulls=0,cursor=None)
        member_proof=ProofMap(self.connection,'date.members:'+group,
            **({'root':head['members'][0],'size':head['members'][1]} if head['members'] else {}))
        reference_proof=ProofMap(self.connection,'date.refs:'+group,
            **({'root':head['refs'][0],'size':head['refs'][1]} if head['refs'] else {}))
        if complete:
            old={r[0]:(int(r[1]),r[2],r[3]) for r in self.connection.execute(
                'SELECT path,multiplicity,contribution,state FROM date_members WHERE group_id=?',(group,))}
            if len(old)!=member_proof.size:raise DateProofUnavailable('date group member coverage lost')
            changes={key:members.get(key) for key in old.keys()|members.keys()}
        else:
            changes=dict(members);old={}
            for path in changes:
                row=self.connection.execute('SELECT multiplicity,contribution,state FROM date_members WHERE group_id=? AND path=?',(group,path)).fetchone()
                if row:old[path]=(int(row[0]),row[1],row[2])
        self.metrics['members_read']=len(old)
        expected=member_proof.get_many(list(old) if complete else list(changes))
        for path in expected:
            value=old.get(path)
            digest=_member_digest(*value) if value else None
            if digest!=expected[path]:raise DateProofUnavailable('date group member corrupt')
        bit_deltas=Counter();member_updates={};removed_contributions=set()
        for path,new in changes.items():
            previous=old.get(path);prepared=None
            if new is not None:
                n,entry=new
                if type(n) is not int or n<=0:raise DateProofUnavailable('invalid date member multiplicity')
                value=_normalized(entry);body=_encode(value);key=_sha(body);state=value[0]
                prepared=(n,key,state)
                self.connection.execute('INSERT OR IGNORE INTO date_contributions VALUES(?,?)',(key,body))
            if previous==prepared:continue
            self.metrics['members_changed']+=1
            for item,sign in ((previous,-1),(prepared,1)):
                if item is None:continue
                n,key,state=item
                row=self.connection.execute('SELECT body FROM date_contributions WHERE key=?',(key,)).fetchone()
                if row is None or _sha(row[0])!=key:raise DateProofUnavailable('date contribution corrupt or missing')
                kind,bitmap,rows,nulls=private_json.loads(row[0])
                if kind!=state:raise DateProofUnavailable('date contribution state changed')
                head['files']+=sign*n
                if kind=='ready':
                    head['known']+=sign*n*rows;head['nulls']+=sign*n*nulls
                    bit_deltas[bitmap]+=sign*n
                else:head[kind]+=sign*n
            if prepared is None:
                self.connection.execute('DELETE FROM date_members WHERE group_id=? AND path=?',(group,path))
                member_updates[path]=None
            else:
                n,key,state=prepared
                self.connection.execute('INSERT INTO date_members VALUES(?,?,?,?,?) ON CONFLICT(group_id,path) DO UPDATE '
                    'SET multiplicity=excluded.multiplicity,contribution=excluded.contribution,state=excluded.state',
                    (group,path,str(n),key,state))
                member_updates[path]=_member_digest(n,key,state)
            if previous:removed_contributions.add(previous[1])
        member_proof.update(member_updates)
        day_deltas,decoded=_date_deltas(bit_deltas,_decode)
        self.metrics['bitmaps_decoded']+=decoded
        bits=_decode(head['bitmap']);reference_updates={}
        reference_keys = reference_proof.get_many([str(day) for day in day_deltas])
        for day,delta in sorted(day_deltas.items()):
            row=self.connection.execute('SELECT value FROM date_references WHERE group_id=? AND day=?',(group,day)).fetchone()
            value=int(row[0]) if row else 0
            if (_sha(_encode(value)) if row else None)!=reference_keys[str(day)]:
                raise DateProofUnavailable('date reference count corrupt')
            value+=delta
            if value<0:raise DateProofUnavailable('negative date reference count')
            if value:
                self.connection.execute('INSERT INTO date_references VALUES(?,?,?) ON CONFLICT(group_id,day) DO UPDATE SET value=excluded.value',(group,day,str(value)))
                reference_updates[str(day)]=_sha(_encode(value));bits|=1<<day
            else:
                self.connection.execute('DELETE FROM date_references WHERE group_id=? AND day=?',(group,day))
                reference_updates[str(day)]=None;bits&=~(1<<day)
            self.metrics['date_rows_updated']+=1
        reference_proof.update(reference_updates)
        if any(type(head[k]) is not int or head[k]<0 for k in ('files','known','pending','invalid','nulls')):
            raise DateProofUnavailable('date group totals corrupt')
        ready=bool(head['files']) and not(head['pending'] or head['invalid'] or head['nulls'])
        result=dict(days=bits.bit_count() if ready else None,known_days=bits.bit_count() if head['files'] else None,
            known_earliest_date=date.fromordinal(_EPOCH+(bits&-bits).bit_length()-1).isoformat() if bits else None,
            known_latest_date=date.fromordinal(_EPOCH+bits.bit_length()-1).isoformat() if bits else None,
            known_count=head['known'],date_files_pending=head['pending'],invalid_date_files=head['invalid'],
            null_date_rows=head['nulls'],day_statistics_state='verified' if ready else 'partial')
        head.update(input_root=input_root,cursor=cursor,members=[member_proof.root,member_proof.size],refs=[reference_proof.root,reference_proof.size],
                    bitmap=encode_bits(bits),result=result)
        body=_encode(head);digest=_sha(_encode(group)+body)
        self.connection.execute('INSERT INTO date_group_heads VALUES(?,?,?) ON CONFLICT(group_id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(group,body,digest))
        for key in removed_contributions:
            self.connection.execute('DELETE FROM date_contributions WHERE key=? AND NOT EXISTS(SELECT 1 FROM date_members WHERE contribution=?)',(key,key))
        return result
