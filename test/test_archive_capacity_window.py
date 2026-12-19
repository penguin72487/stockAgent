"""Exercise the real cold recovery loop, SQLite journal and lock inodes.
Only the codec input, capacity/source observations and the directories are synthetic.
"""
import fcntl
import hashlib
import json
import os
import time
from contextlib import closing, contextmanager, ExitStack
from pathlib import Path
from types import SimpleNamespace

import pytest
from stockagent.data_sync import archive_capacity_recovery as recovery


def locked(f):
    with f.open("r+b") as fd:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


@pytest.mark.parametrize("scenario",[
    "public", "private", "other_reader", "writer_busy", "version_busy",
    "measured_primary", "only_large", "long_low", "warm_owner",
    "policy_change", "placement_db_missing", "object_changed", "one_read_lease",
])
def test_warm_capacity_entry(tmp_path,monkeypatch,scenario):
    base, cold, control, local = [tmp_path/x for x in ('workspace','cold','control','journal')]
    for x in (base,cold,control,local): x.mkdir(mode=0o700)
    registered = dict(cold_residency='D',workspace_root=str(base),state_root=str(control),
                      workspace_headroom=dict(requested_at_epoch=17))
    paths = [control/"dataset-versions/owner.lock",control/"source-replication-owner.lock",
             control/"catalog-owner.lock",cold/".local-state/locks/publish-retention-global.lock"]
    private = scenario == "private"
    prefix = recovery.tiers.PRIVATE_PREFIX if private else ''
    if private:paths.append(cold/prefix/'.local-state/locks/publish-retention-global.lock')
    writer=base/'migration/cold-install-write-owner.lock'
    for path in paths+[writer]:
        path.parent.mkdir(parents=True,exist_ok=True)
        path.touch(mode=0o600)
    policyfile=control/'config.json'
    policyfile.write_text(json.dumps(dict(state_root=str(control),cold_root=str(cold))))
    (control/'workspace-headroom.json').write_text(json.dumps({
        'contract':recovery.RETURN_CONTRACT,'apply':True,'cold_residency':'D','requested_at_epoch':17,
        'observed_at_epoch':time.time(),'remaining_archive_bytes':500000,
        'smallest_remaining_object_bytes':10000}))
    monkeypatch.setattr(recovery.tiers,'AUTHORITY',cold)
    monkeypatch.setattr(recovery.tiers,'CONTROL_POLICY',policyfile)
    monkeypatch.setattr(recovery.placement,'load_policy',lambda:dict(registered))
    recovery.placement.Locations(control,base,cold).initialize()
    monkeypatch.setattr(recovery,'_check_d_primary_mount',lambda root: None)
    monkeypatch.setattr(recovery,'shutil',SimpleNamespace(
        disk_usage=lambda *_:SimpleNamespace(free=recovery.D_RESERVE_BYTES)))
    names=[]
    dbfile=local/'return-capacity.sqlite3'
    with closing(recovery.open_inventory(dbfile)) as db, db:
        for size in (30000,20000,10000):
            payload=b"q"*size
            h=hashlib.sha256(payload).hexdigest()
            obj=prefix+f'objects/packs/{h[:2]}/{h}.zip'
            file=cold/obj
            file.parent.mkdir(parents=True,exist_ok=True)
            file.write_bytes(payload)
            names.append(file)
            db.execute("INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,benefit) "
                       "VALUES(?,?,?,?,?,?,'ready',0.9)",(obj,*recovery.generation(file.stat())))
        if scenario in ('measured_primary','only_large','long_low','warm_owner'):
            # 20,000-byte completed sample at 120 s. First object is 30,000 B.
            prior_detail=json.dumps(dict(native_full_sha_verified=True,already_stable=False,
                                          lease_seconds=120))
            db.execute("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,finished,detail)
                          VALUES('proof',?,1,20000,1,1,'verified',?,?)""",
                       (cold.stat().st_dev,time.time()-5,prior_detail))
            if scenario=='only_large':
                db.execute("UPDATE objects SET retry=? WHERE state='ready' AND bytes<=20000",(time.time()+600,))
            if scenario=='long_low':
                db.execute("UPDATE objects SET benefit=0.02 WHERE state='ready'")
                monkeypatch.setattr(recovery,'discover',lambda *_:None)
    admissions=[]
    completed=[]
    windows=[]
    token=object()
    def warm():
        assert not any(locked(x) for x in paths+[writer])
        admissions.append("warm")
        return token
    monkeypatch.setattr(recovery,"process_references_many",lambda files,**kw:
                        files if scenario=="one_read_lease" and files[0]==names[1] else [])
    def encode(rows,policy,*,session,**kw):
        assert session is token and len(rows)==1 and all(locked(x) for x in paths+[writer])
        item=rows[0]
        assert item['sha256']==hashlib.sha256((cold/item['path']).read_bytes()).hexdigest()
        completed.append(item['bytes'])
        assert len(completed)==len(set(completed)), 'no replay'
        return [dict(sha256=item['sha256'],bytes=item['bytes'],native_full_sha_verified=True,
                     already_stable=False,before_allocated_bytes=8192,after_allocated_bytes=4096)]
    monkeypatch.setattr(recovery.tiers,'native_compress',encode)
    original_window=recovery.tiers.publication_window
    @contextmanager
    def observe(rows,**opts):
        with original_window(rows,**opts):
            yield
        assert not any(locked(x) for x in paths+[writer])
        windows.append(tuple(completed))
        if len(windows)==2:
            expected=20000 if scenario in ('measured_primary','long_low','warm_owner') else 30000
            assert completed==[expected], 'first object only'
            if scenario=='other_reader':
                handle=other.enter_context(paths[-1].open('r+b'))
                fcntl.flock(handle,fcntl.LOCK_SH|fcntl.LOCK_NB)
            elif scenario in ('writer_busy','version_busy'):
                handle=other.enter_context((writer if scenario=='writer_busy' else paths[0]).open('r+b'))
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
            elif scenario=='policy_change':
                registered['changed']=True
            elif scenario=='placement_db_missing':
                monkeypatch.setattr(recovery.placement.Locations,'_reader',lambda self:None)
            elif scenario=='object_changed':
                os.utime(names[1],ns=(1,2))
    monkeypatch.setattr(recovery.tiers,'publication_window',observe)
    policy=dict(maximum_cycle_seconds=120,maximum_cycle_bytes=2**20,
                maximum_cycle_objects=8,native_batch_bytes=2**20,
                minimum_object_bytes=1000,state_root=str(local))
    with ExitStack() as other:
        if scenario=='warm_owner':
            @contextmanager
            def process(**kw):
                yield warm()
            monkeypatch.setattr(recovery.tiers,'capacity_session',process)
            no_further_grant=lambda *args,**kw:None
            monkeypatch.setattr(recovery,'next_install_demand',no_further_grant)
            monkeypatch.setattr(recovery,'steady_write_requirement',no_further_grant)
            monkeypatch.setattr(recovery,'return_can_take_turn',lambda *args,**kw:False)
            monkeypatch.setattr(recovery.shutil,'disk_usage',
                 lambda path:SimpleNamespace(free=recovery.D_RESERVE_BYTES+(2**20 if len(completed)==3 else 0)))
            out=recovery.fund_returns(policy,state_root=local)
            assert out is None
            assert completed==[20000,10000,30000] and admissions==['warm']
            assert all(x.is_file() for x in names) and not any(locked(x) for x in paths+[writer])
            return
        out=recovery.run(policy,state_root=local,admitted_session=warm)
    assert admissions==['warm']
    if scenario in ('measured_primary','long_low','only_large'):
        wanted={'measured_primary':[20000,10000],'long_low':[20000],'only_large':[30000]}[scenario]
        assert completed==wanted and out['verified_objects']==len(completed)+1
        assert not any(locked(x) for x in paths+[writer])
        return
    if scenario in ('public','private'):
        assert completed==[30000,20000,10000] and len(windows)==4
    elif scenario in ('object_changed','one_read_lease'):
        assert completed==[30000,10000]
    else:
        assert completed==[30000] and out['state']=='waiting_owner'
    assert out['verified_objects']==len(completed)
    with closing(recovery.open_inventory(dbfile)) as db:
        assert db.execute("SELECT count(*) FROM objects WHERE state='verified'").fetchone()[0]==len(completed)
    assert all(x.is_file() for x in names) and not any(locked(x) for x in paths+[writer])


@pytest.mark.parametrize("fault", ["old", "future", "other_device", "already_stable",
                                   "bad_json","zero", "interrupted","unverified", "no_sample"])
def test_no_measurement_keeps_first_grant(tmp_path,fault):
    with closing(recovery.open_inventory(tmp_path/'q')) as db,db:
        if fault!='no_sample':
            proof = dict(already_stable=fault=='already_stable', native_full_sha_verified=fault!='unverified',
                         lease_seconds=0 if fault=='zero' else 1)
            db.execute("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,finished,detail,interrupted)
                          VALUES('proof',?,2,10,1,1,'verified',?,?,?)""",
                       (4 if fault=='other_device' else 3,
                        1 if fault=='old' else 20000 if fault=='future' else 9985,
                        'oops' if fault=='bad_json' else json.dumps(proof), int(fault=='interrupted')))
        limit=recovery._measured_wave_limit(db,now=10000,device=3,seconds=5,maximum=512,probe_bytes=1)
        assert limit is None
        first=[dict(bytes=500,state='ready',benefit=.90)]
        assert recovery._short_wave(db,first,bound=limit,device=3,now=10000,limit=32,
                                    minimum_saving=.05,private=False) is first

@pytest.mark.parametrize("kind",["private","public","intent","review","sole_large","positive_fallback"])
def test_alternate_is_scoped_query_and_never_starves_only_candidate(tmp_path,kind):
    with closing(recovery.open_inventory(tmp_path/'q')) as db,db:
        prefix=recovery.tiers.PRIVATE_PREFIX if kind=='private' else ''
        alternate='' if kind=='private' else recovery.tiers.PRIVATE_PREFIX
        items=[(prefix+'objects/funded',1,50,.8,0),
               (prefix+'objects/alternate',1,30,.2,0),
               (prefix+'objects/zero',1,10,0,0),
               (alternate+'objects/sibling',1,40,.99,0),
               (prefix+'objects/old',2,40,.99,0),
               (prefix+'objects/deferred',1,40,.99,9999)]
        if kind=='positive_fallback':
            items[0]=(prefix+'objects/funded',1,50,.02,0)
            items[1]=(prefix+'objects/alternate',1,30,.01,0)
        db.executemany("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,benefit,retry)
                         VALUES(?,?,1,?,1,1,'ready',?,?)""",items)
        first=[dict(bytes=500,state=kind if kind in ('intent','review') else 'ready',benefit=.90)]
        use=[] if kind=='positive_fallback' else first
        got=recovery._short_wave(db,use,bound=20 if kind=='sole_large' else 60,device=1,now=5000,
                                 limit=32,minimum_saving=.05,private=kind=='private')
        if kind in ('intent','review','sole_large'):
            assert got is first
        else:
            assert [r['path'] for r in got]==[z[0] for z in items[:(1 if kind=='positive_fallback' else 2)]]
        assert db.execute("select count(*) from objects where state='ready'").fetchone()[0]==6

def test_measured_limit_prefers_recent_larger_objects(tmp_path):
    with closing(recovery.open_inventory(tmp_path/'q')) as db,db:
        for i,(size,seconds) in enumerate([(1,1000),(100,2),(100,3),(100,4),(100,5)]):
            proof=dict(already_stable=False,native_full_sha_verified=True,lease_seconds=seconds)
            db.execute("""INSERT INTO objects(path,device,inode,bytes,mtime,mode,state,finished,detail)
                         VALUES(?,1,1,?,1,1,'verified',4999,?)""",(str(i),size,json.dumps(proof)))
        result=recovery._measured_wave_limit(db,now=5000,device=1,seconds=10,maximum=2000,probe_bytes=50)
        assert result==250
