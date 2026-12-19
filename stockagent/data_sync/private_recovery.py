"""Private archive names retained for independently verified exact reconstruction.
This registry only adds protection. An unlisted object is not a deletion permit.
The declaration is a fixed SHA in the reviewed reader generation. On a missing or
changed declaration private retirement fails before selecting or mutating names.
"""
from pathlib import Path
from functools import lru_cache
import os,hashlib,json,stat,re
from stockagent.data_sync.desync_snapshots import SnapshotError
EXPECTED='aebe94814f1bf000d6811e8cc8b7d73a777d9b0fc9646d1f32031c90eab644f8'
REGISTRY=Path('/var/lib/stockagent-packed-retention/recovery-sets')/(EXPECTED+'.json')
PRIVATE='.local-state/private-history'
AUTHORITIES=(Path('/srv/stockagent-packed'),Path('/mnt/d/stockagent-cold-primary/packed'),Path('/srv/stockagent-d-volume/stockagent-cold-primary/packed'))
def require(test):
    if not test:raise SnapshotError('private reconstruction protection unavailable or changed')
def identity(st):
    require(st.st_mode==0o100400 and st.st_nlink==1 and st.st_uid==0 and 0<st.st_size<=65536)
    return st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns
@lru_cache(maxsize=1)
def _decode(path,signature):
    require(path.resolve(strict=True)==path)
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC|os.O_NONBLOCK)
    with os.fdopen(fd,'rb') as source:
        require(identity(os.fstat(fd))==signature)
        raw=source.read(signature[2]+1)
        require(identity(os.fstat(fd))==signature)
    require(hashlib.sha256(raw).hexdigest()==EXPECTED)
    d=json.loads(raw)
    require(d['contract']=='stockagent.private_archive_retention.v1' and d['dataset']=='finmind-free'
            and d['allow_disposal'] is False and len(d['donors'])==d['protected_source_count']==300
            and d['former_rows']==311 and d['members']==9911226 and sum(d['donors'].values())==37355144139)
    require(all(re.fullmatch('[0-9a-f]{64}',key) and type(n) is int and n>0 for key,n in d['donors'].items()))
    return frozenset('objects/packs/'+h[:2]+'/'+h+'.zip' for h in d['donors'])
def fixed():
    try:
        st=identity(REGISTRY.lstat())
        result=_decode(REGISTRY,st)
        require(identity(REGISTRY.lstat())==st)
        return result
    except (OSError,TypeError,KeyError,ValueError,RecursionError) as exc:
        raise SnapshotError('private reconstruction protection failed validation') from exc
def retained(cold):
    root=Path(cold)
    if root in (p/PRIVATE for p in AUTHORITIES):
        return fixed()
    return frozenset()
def protect(cold,relatives):
    # Remove only already protected names from a new candidate plan. Keep sort order.
    fixed_names=retained(cold)
    if isinstance(relatives,set):return relatives-fixed_names
    return [x for x in relatives if x not in fixed_names]
def fence(cold,relatives):
    # Never rewrite an existing journal to drop an entry that has a pending intent.
    protected=retained(cold)
    public=Path(cold) in AUTHORITIES
    if not protected and not public:return
    for rel in relatives:
        if type(rel) is not str or not rel or Path(rel).is_absolute() or '..' in Path(rel).parts or '\\' in rel:
            raise SnapshotError('invalid private retirement path')
        name=Path(rel).as_posix()
        if public:
            if not name.startswith(PRIVATE+'/'):continue
            if not protected:protected=fixed()
            name=name[len(PRIVATE)+1:]
        if name in protected:raise SnapshotError('retirement target is retained for private reconstruction')
