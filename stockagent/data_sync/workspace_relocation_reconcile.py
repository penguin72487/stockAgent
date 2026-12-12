"""Refresh one source-bound subtree of an uncommitted workspace relocation.

The caller must fence the original writer(s), hold their native locks, and
establish that the old copy owner has released the three trees. This helper
preserves the previous payload and index. Its result still requires the full
canonical source/destination verification before a workspace is admitted.
"""
from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import time
import uuid

from downloader.artifact_io import atomic_write_bytes, atomic_write_json
from scripts.relocate_root_backup_alias import exchange_names
from stockagent.data_sync import workspace_relocation as relocation

CONTRACT = 'workspace_relocation_subtree_reconciliation_v1'


def _receipt(path, value):
    atomic_write_json(path, value, durable=True)


def append_new_members(source, destination, evidence, *, guard=lambda:None, progress=None):
    """Extend an UNSEALED copy journal with actual newly observed SDK names.

    Existing file rows and every prior E payload remain unchanged. Only changed
    directories are listed; unchanged directories need one fresh inode stat.
    The normal copy still verifies the complete C/E namespaces and SHA values.
    A transaction-local delta retains old directory metadata and the old intent;
    no source value, completed copy or published identity can be rebased here.
    """
    source,destination,evidence=(Path(p).absolute() for p in (source,destination,evidence))
    if (any(p.resolve(strict=True)!=p for p in (source,destination,evidence))
            or source==destination or source in destination.parents or destination in source.parents
            or (evidence/'copy-result.json').exists()):
        raise ValueError('SDK append requires disjoint unsealed original trees')
    intent_path=evidence/'intent.json';index=evidence/'files.sqlite'
    if intent_path.is_symlink() or index.is_symlink():
        raise ValueError('SDK append controls redirected')
    original=json.loads(intent_path.read_bytes())
    if (original.get('contract')!='workspace_exact_relocation_v1' or original.get('state')!='indexed'
            or original.get('source')!=str(source) or original.get('destination')!=str(destination)
            or original.get('excluded_subtrees') or original.get('preserve_symlinks')):
        raise ValueError('SDK append intent identity differs')
    with closing(sqlite3.connect(index)) as db:
        # The journal and row extension commit together. If the atomic intent
        # write was interrupted, restore ONLY that recorded logical revision.
        if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sdk_namespace_appends'").fetchone():
            saved=db.execute('SELECT record FROM sdk_namespace_appends ORDER BY rowid DESC LIMIT 1').fetchone()
            if saved:
                revision=json.loads(saved[0])
                if original==revision['old_intent']:
                    _receipt(intent_path,revision['new_intent']);original=revision['new_intent']
                elif original!=revision['new_intent']:
                    raise ValueError('SDK append intent is outside its committed revision')
        captured_root=relocation.signature(source)
        old_root=original.get('source_root_signature')
        if (isinstance(old_root,list) and len(old_root)==9 and old_root[0]!=captured_root[0]):
            # A WSL remount can renumber C's block device without changing
            # any inode generation. Reuse the canonical enrolled-C guard;
            # never infer this from equal names or bypass a changed inode.
            from stockagent.data_sync.workspace_source_handoff import _source_device_rebind
            binding=_source_device_rebind(source,old_root,captured_root)
            if binding is None:
                raise ValueError('SDK append source root identity changed')
            old_device,new_device=binding
            new_intent={**original,'source_root_signature':captured_root}
            record={'contract':CONTRACT+'.device-only','state':'committed',
                'old_intent':original,'new_intent':new_intent,
                'old_device':old_device,'new_device':new_device,
                'source_files_deleted':0,'existing_E_payloads_changed':0,
                'source_values_and_hashes_changed':False,
                'full_namespace_and_SHA_verification_still_required':True,
                'observed_at_epoch':time.time()}
            checked_at=time.monotonic()
            def check_sql_progress():
                nonlocal checked_at
                if time.monotonic()-checked_at>=1:
                    guard();checked_at=time.monotonic()
                    if progress is not None:
                        progress({'stage':'reconciling_SDK_remounted_index',
                                  'inventory_items_total':original['entries']})
                return 0
            db.set_progress_handler(check_sql_progress,100000)
            try:
                with db:
                    db.execute('BEGIN IMMEDIATE')
                    guard()
                    invalid=db.execute("SELECT 1 FROM files WHERE json_array_length(sig)!=9 "
                        "OR json_type(sig,'$[0]')!='integer' OR json_extract(sig,'$[0]')!=? LIMIT 1",
                        (old_device,)).fetchone()
                    if invalid:
                        raise ValueError('SDK device binding found an unknown indexed source device')
                    # The canonical namespace checker also binds json.dumps
                    # formatting. Numeric signatures use comma-space, while
                    # SQLite json_set emits compact JSON.
                    changed=db.execute("UPDATE files SET sig=replace(json_set(sig,'$[0]',?),',',', ')",
                                       (new_device,)).rowcount
                    if relocation.signature(source)!=captured_root:
                        raise BlockingIOError('SDK source changed during device binding')
                    guard()
                    record['indexed_rows']=changed
                    encoded=json.dumps(record,sort_keys=True,separators=(',',':'))
                    identity=hashlib.sha256(encoded.encode()).hexdigest()
                    db.execute('CREATE TABLE IF NOT EXISTS sdk_namespace_appends(identity TEXT PRIMARY KEY,record TEXT NOT NULL)')
                    db.execute('INSERT INTO sdk_namespace_appends VALUES(?,?)',(identity,encoded))
            finally:
                db.set_progress_handler(None,0)
            # Same transaction/recovery protocol as append-only revisions:
            # an interrupted intent write replays only this committed record.
            _receipt(intent_path,new_intent)
            original=new_intent;old_root=captured_root
        stable=(0,1,2,6,7)
        if (not isinstance(old_root,list) or len(old_root)!=9
                or any(old_root[i]!=captured_root[i] for i in stable)):
            raise ValueError('SDK append source root identity changed')
        version=db.execute('PRAGMA data_version').fetchone()[0]
        additions={};updates=[];checked=0;last_report=0.
        def report():
            nonlocal last_report
            now=time.monotonic()
            if progress is not None and (checked==0 or now-last_report>=1):
                progress({'stage':'reconciling_SDK_appended_history',
                          'inventory_items_completed':checked,
                          'inventory_items_total':original['entries']-original['files']+1,
                          'new_files':sum(r[0]=='file' for r in additions.values())})
                last_report=now
        def capture_new(path,relative):
            pending=[(path,relative)]
            while pending:
                guard();current,name=pending.pop()
                info=current.lstat();sig=relocation.signature_from_stat(info)
                if info.st_dev!=captured_root[0] or not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
                    raise ValueError('SDK append found redirected or special new source')
                kind='directory' if stat.S_ISDIR(info.st_mode) else 'file'
                additions[name]=(kind,sig,info.st_size if kind=='file' else 0)
                if kind=='directory':
                    with os.scandir(current) as children:
                        pending.extend((Path(child.path),name+'/'+child.name) for child in children)
                    if relocation.signature(current)!=sig:
                        raise BlockingIOError('SDK new directory changed during capture')
        def check_directory(name,old_encoded):
            nonlocal checked
            guard();path=source/name if name else source
            old=json.loads(old_encoded);current=relocation.signature(path)
            if current==old:
                checked+=1;report();return
            if not stat.S_ISDIR(current[2]) or any(current[i]!=old[i] for i in stable):
                raise ValueError('SDK append changed an existing directory identity')
            prefix=name+'/' if name else ''
            if prefix:
                cursor=db.execute("SELECT path FROM files WHERE path>=? AND path<? "
                    "AND instr(substr(path,?),'/')=0",(prefix,prefix+'\U0010ffff',len(prefix)+1))
            else:
                cursor=db.execute("SELECT path FROM files WHERE instr(path,'/')=0")
            try:expected={row[0][len(prefix):] for row in cursor}
            finally:cursor.close()
            seen=set()
            with os.scandir(path) as children:
                for child in children:
                    seen.add(child.name)
                    if child.name not in expected:
                        capture_new(Path(child.path),prefix+child.name)
            if expected-seen:
                raise ValueError('SDK append found removed original names; preserve both copies')
            if relocation.signature(path)!=current:
                raise BlockingIOError('SDK directory changed during namespace extension')
            if name:updates.append((name,old_encoded,json.dumps(current)))
            checked+=1;report()
        report()
        check_directory('',json.dumps(old_root))
        directories=db.execute("SELECT path,sig FROM files WHERE kind='directory'")
        try:
            for name,encoded in directories:check_directory(name,encoded)
        finally:directories.close()
        if relocation.signature(source)!=captured_root or db.execute('PRAGMA data_version').fetchone()[0]!=version:
            raise BlockingIOError('SDK source/index changed during append census')
        if not additions and not updates and captured_root==old_root:
            return {'state':'unchanged','added_files':0,'source_files_deleted':0}
        for name,(_,sig,_) in additions.items():
            if relocation.signature(source/name)!=sig:
                raise BlockingIOError('SDK new member changed before journal commit')
        added_files=sum(kind=='file' for kind,_,_ in additions.values())
        new_intent={**original,'source_root_signature':captured_root,
                    'entries':original['entries']+len(additions),'files':original['files']+added_files,
                    'logical_bytes':original['logical_bytes']+sum(row[2] for row in additions.values())}
        record={'contract':CONTRACT+'.append-only','state':'committed','old_intent':original,
                'new_intent':new_intent,'old_directory_rows':[(name,old) for name,old,_ in updates],
                'added_paths':sorted(additions),'added_files':added_files,'source_files_deleted':0,
                'existing_E_payloads_changed':0,'full_namespace_and_SHA_verification_still_required':True,
                'observed_at_epoch':time.time()}
        encoded=json.dumps(record,sort_keys=True,separators=(',',':'))
        identity=hashlib.sha256(encoded.encode()).hexdigest()
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS sdk_namespace_appends(identity TEXT PRIMARY KEY,record TEXT NOT NULL)')
            if db.execute('PRAGMA data_version').fetchone()[0]!=version:
                raise BlockingIOError('SDK index writer changed before append commit')
            db.executemany('INSERT INTO files(path,kind,sig,sha,bytes,state) VALUES(?,?,?,NULL,?,\'pending\')',
                ((name,kind,json.dumps(sig),size) for name,(kind,sig,size) in additions.items()))
            for name,old,new in updates:
                if db.execute('UPDATE files SET sig=? WHERE path=? AND kind=\'directory\' AND sig=?',
                              (new,name,old)).rowcount!=1:
                    raise ValueError('SDK original directory row changed before append commit')
            db.execute('INSERT INTO sdk_namespace_appends VALUES(?,?)',(identity,encoded))
        _receipt(intent_path,new_intent)
        return {'state':'appended','identity_sha256':identity,'added_files':added_files,
                'added_entries':len(additions),'source_files_deleted':0,'existing_E_payloads_changed':0}


def _copy_exact(source: Path, target: Path, expected_sha: str):
    """Retain the old evidence bytes; never replace a prior backup."""
    if target.exists():
        if relocation.digest(target, no_follow=True) != expected_sha:
            raise ValueError('existing reconciliation backup has different bytes')
        return
    temporary = target.with_name(target.name+'.partial-'+uuid.uuid4().hex)
    before = relocation.signature(source)
    with source.open('rb') as reader, temporary.open('xb') as writer:
        shutil.copyfileobj(reader, writer, length=8*1024**2)
        writer.flush()
        os.fsync(writer.fileno())
    if (relocation.signature(source) != before or relocation.digest(temporary, no_follow=True) != expected_sha
            or relocation.digest(source, no_follow=True) != expected_sha):
        raise ValueError('original index changed during exact backup')
    os.link(temporary, target, follow_symlinks=False)
    temporary.unlink()
    relocation.sync_filesystem(target.parent)


def _subtree_counts(db, prefix):
    return db.execute("SELECT count(*),coalesce(sum(kind='file'),0),coalesce(sum(bytes),0) FROM files "
                      "WHERE path >= ? AND path < ?", (prefix+'/', prefix+'0')).fetchone()


def _not_mount(target):
    from scripts.provider_workspace_namespace import mount_state
    return not any(mount_state(target))


def reconcile_files(source, destination, evidence, changes, journal, *, guard=lambda:None, nested_members=False):
    """Refresh captured file generations, retaining every replaced E beforeimage.

    This is only an uncommitted relocation repair. The caller owns source and
    file-writer fences; the complete normal relocation proof remains required.
    An atomic exchange and an exact index backup make every step resumable.
    """
    source,destination,evidence,journal=map(lambda p:Path(p).absolute(),(source,destination,evidence,journal))
    if type(nested_members) is not bool:
        raise ValueError('nested reconciliation must be explicitly selected')
    for path in (source,destination,evidence):
        if path.is_symlink() or path.resolve(strict=True)!=path:
            raise ValueError('file reconciliation path is redirected')
    if journal.is_relative_to(destination) or journal.parent.resolve(strict=True)!=journal.parent:
        raise ValueError('file reconciliation journal overlaps or is redirected')
    journal.mkdir(mode=0o700,exist_ok=True)
    if journal.is_symlink() or journal.stat().st_dev!=destination.stat().st_dev:
        raise ValueError('file reconciliation needs the same private destination filesystem')
    plan_path=journal/'files-reconciliation.json'
    main_index,main_intent=evidence/'files.sqlite',evidence/'intent.json'
    payload=journal/'payload';candidate=journal/'candidate.sqlite'
    if plan_path.exists():
        plan=json.loads(plan_path.read_bytes())
        if (plan.get('contract')!=CONTRACT+'.files' or plan.get('source')!=str(source)
                or plan.get('destination')!=str(destination) or plan.get('evidence')!=str(evidence)
                or plan.get('nested_members',False) is not nested_members):
            raise ValueError('file reconciliation journal identity differs')
    else:
        if (evidence/'copy-result.json').exists():
            raise ValueError('completed source proof cannot be reconciled')
        original_bytes=main_intent.read_bytes();original=json.loads(original_bytes)
        current=relocation.signature(source)
        previous=original.get('source_root_signature')
        if (original.get('state')!='indexed' or original.get('source')!=str(source)
                or original.get('destination')!=str(destination) or not isinstance(previous,list)
                or len(previous)!=9 or any(current[k]!=previous[k] for k in (0,1,2,6,7))):
            raise ValueError('uncommitted file reconciliation source identity differs')
        wal=main_index.with_name(main_index.name+'-wal')
        if wal.exists() and wal.stat().st_size:
            raise ValueError('file reconciliation index has a live WAL')
        rows=[]
        with closing(sqlite3.connect(main_index.as_uri()+'?mode=ro',uri=True)) as db:
            for name,expected in sorted(changes.items()):
                path=Path(name)
                if ((len(path.parts)!=1 and not nested_members) or path.is_absolute() or not path.parts
                        or '..' in path.parts or path.as_posix()!=name or '.download.lock' in path.parts
                        or relocation.signature(source/name)!=expected or not stat.S_ISREG(expected[2])):
                    raise ValueError('file reconciliation requires fixed regular members within its selected scope')
                row=db.execute('SELECT kind,sig,sha,bytes,state FROM files WHERE path=?',(name,)).fetchone()
                if row is None or row[0]!='file':
                    raise ValueError('file reconciliation cannot add an unknown source member')
                old=destination/name
                if old.parent.resolve(strict=False)!=old.parent:
                    raise ValueError('file reconciliation destination parent is redirected')
                before=relocation.signature(old) if old.exists() and not old.is_symlink() else None
                old_sha=relocation.digest(old,no_follow=True) if before is not None else None
                if nested_members and row[4]=='verified' and old_sha!=row[2]:
                    raise ValueError('verified SDK E beforeimage differs from its original captured SHA')
                if before is not None and relocation.signature(old)!=before:
                    raise ValueError('previous E payload changed during reconciliation planning')
                rows.append({'path':name,'old_index_signature':json.loads(row[1]),
                    'old_index_sha256':row[2],'old_index_state':row[4],
                    'old_E_signature':before,'old_E_sha256':old_sha,'new_source_signature':expected})
        old_sha=relocation.digest(main_index,no_follow=True)
        _copy_exact(main_index,journal/'index-before.sqlite',old_sha)
        atomic_write_bytes(journal/'intent-before.json',original_bytes,durable=True)
        plan={'contract':CONTRACT+'.files','state':'planned','source':str(source),
            'destination':str(destination),'evidence':str(evidence),'old_index_sha256':old_sha,
            'original_intent_sha256':hashlib.sha256(original_bytes).hexdigest(),
            'captured_source_root_signature':current,'changes':rows,'source_files_deleted':0,
            'full_relocation_still_requires_verification':True}
        if nested_members:plan['nested_members']=True
        _receipt(plan_path,plan)
    if plan['state']=='planned':
        payload.mkdir(mode=0o700,exist_ok=True)
        for row in plan['changes']:
            guard();name=row['path'];expected=row['new_source_signature']
            _,digest,_=relocation._copy((name,json.dumps(expected),expected[3]),source,payload,
                progress=lambda *_:guard(),defer_sync=True)
            row.update(new_sha256=digest,new_E_signature=relocation.signature(payload/name))
        relocation.sync_filesystem(payload)
        if candidate.exists() and relocation.digest(candidate,no_follow=True)!=plan['old_index_sha256']:
            if candidate.is_symlink() or not stat.S_ISREG(candidate.lstat().st_mode):
                raise ValueError('interrupted candidate index is redirected')
            os.rename(candidate,journal/('interrupted-candidate-'+uuid.uuid4().hex+'.sqlite'))
        _copy_exact(journal/'index-before.sqlite',candidate,plan['old_index_sha256'])
        with closing(sqlite3.connect(candidate)) as db:
            db.execute('PRAGMA journal_mode=DELETE')
            for row in plan['changes']:
                sig=row['new_source_signature']
                db.execute("UPDATE files SET sig=?,sha=?,bytes=?,state='verified' WHERE path=?",
                           (json.dumps(sig),row['new_sha256'],sig[3],row['path']))
            db.commit()
            logical=db.execute("SELECT coalesce(sum(bytes),0) FROM files WHERE kind='file'").fetchone()[0]
            if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sdk_namespace_appends'").fetchone():
                original_raw=(journal/'intent-before.json').read_bytes()
                if hashlib.sha256(original_raw).hexdigest()!=plan['original_intent_sha256']:
                    raise ValueError('file reconciliation original intent changed')
                original=json.loads(original_raw)
                new_intent={**original,'source_root_signature':plan['captured_source_root_signature'],
                    'logical_bytes':logical,'source_file_reconciliations':[
                        *original.get('source_file_reconciliations',[]),str(plan_path)]}
                revision={'contract':CONTRACT+'.file-reconciliation-intent','old_intent':original,
                    'new_intent':new_intent,'file_reconciliation_journal':str(plan_path),'source_files_deleted':0}
                encoded=json.dumps(revision,sort_keys=True,separators=(',',':'))
                db.execute('INSERT INTO sdk_namespace_appends VALUES(?,?)',
                           (hashlib.sha256(encoded.encode()).hexdigest(),encoded))
                plan['new_intent']=new_intent
                db.commit()
        relocation.sync_filesystem(journal)
        plan.update(state='prepared',candidate_index_sha256=relocation.digest(candidate,no_follow=True),
                    logical_bytes=logical)
        _receipt(plan_path,plan)
    if plan['state']=='prepared':
        for row in plan['changes']:
            guard();target,staged=destination/row['path'],payload/row['path']
            if target.parent.resolve(strict=False)!=target.parent:
                raise ValueError('file reconciliation exchange parent is redirected')
            target.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
            target_id=relocation.signature(target)[:2] if target.exists() else None
            stage_id=relocation.signature(staged)[:2] if staged.exists() else None
            old_id=row['old_E_signature'][:2] if row['old_E_signature'] else None
            new_id=row['new_E_signature'][:2]
            if (target_id,stage_id)==(old_id,new_id):
                if old_id is None:os.rename(staged,target)
                else:exchange_names(staged,target)
            elif (target_id,stage_id)!=(new_id,old_id):
                raise ValueError('file reconciliation exchange identities differ; preserve both')
        relocation.sync_filesystem(destination)
        plan.update(state='exchanged');_receipt(plan_path,plan)
    if plan['state']=='exchanged':
        guard();observed=relocation.digest(main_index,no_follow=True)
        if observed==plan['old_index_sha256']:
            if relocation.digest(candidate,no_follow=True)!=plan['candidate_index_sha256']:
                raise ValueError('candidate file reconciliation index changed')
            os.replace(candidate,main_index)
        elif observed!=plan['candidate_index_sha256']:
            raise ValueError('file reconciliation main index has an unknown generation')
        original=json.loads((journal/'intent-before.json').read_bytes())
        if hashlib.sha256((journal/'intent-before.json').read_bytes()).hexdigest()!=plan['original_intent_sha256']:
            raise ValueError('file reconciliation original intent changed')
        if 'new_intent' in plan:
            original=plan['new_intent']
        else:
            original.update(source_root_signature=plan['captured_source_root_signature'],logical_bytes=plan['logical_bytes'])
            original['source_file_reconciliations']=[*original.get('source_file_reconciliations',[]),str(plan_path)]
        _receipt(main_intent,original);relocation.sync_filesystem(evidence)
        plan.update(state='complete',completed_at_epoch=time.time(),retained_previous_payload=str(payload))
        _receipt(plan_path,plan)
    return plan


def reconcile_subtree(source: Path, destination: Path, evidence: Path, subtree: str, journal: Path,
                      *, workers=8, sync_batch_files=512):
    source, destination, evidence, journal = (Path(p).absolute() for p in (source, destination, evidence, journal))
    relative = Path(subtree)
    if (not subtree or len(relative.parts) != 1 or relative.is_absolute() or '..' in relative.parts
            or str(relative) != subtree):
        raise ValueError('reconciliation requires one exact source subtree')
    if (source.resolve(strict=True) != source or destination.resolve(strict=True) != destination
            or evidence.resolve(strict=True) != evidence or journal.is_relative_to(destination)):
        raise ValueError('reconciliation paths must be unredirected and disjoint')
    target, origin = destination/relative, source/relative
    if (origin.is_symlink() or target.is_symlink() or not origin.is_dir() or not target.is_dir()
            or origin.resolve() != origin or target.resolve() != target or not _not_mount(target)):
        raise ValueError('source or original target subtree is redirected or mounted')
    journal.mkdir(mode=0o700, parents=True, exist_ok=True)
    if journal.stat().st_dev != destination.stat().st_dev:
        raise ValueError('the retained payload and replacement must share the destination filesystem')
    plan_path, old_intent_path = journal/'reconciliation.json', journal/'intent-before.json'
    main_intent, main_index = evidence/'intent.json', evidence/'files.sqlite'
    stage, stage_evidence, backup = journal/'staged-payload', journal/'staged-evidence', journal/'index-before.sqlite'
    if plan_path.exists():
        plan = json.loads(plan_path.read_bytes())
        if (plan.get('contract') != CONTRACT or plan.get('source') != str(source)
                or plan.get('destination') != str(destination) or plan.get('evidence') != str(evidence)
                or plan.get('subtree') != subtree):
            raise ValueError('reconciliation journal identity differs')
        original_bytes = old_intent_path.read_bytes()
        if hashlib.sha256(original_bytes).hexdigest() != plan.get('old_intent_sha256'):
            raise ValueError('retained original intent changed')
        original = json.loads(original_bytes)
    else:
        if (evidence/'copy-result.json').exists():
            raise ValueError('a completed relocation is not an uncommitted copy')
        original_bytes = main_intent.read_bytes()
        original = json.loads(original_bytes)
        if (original.get('state') != 'indexed' or original.get('source') != str(source)
                or original.get('destination') != str(destination)
                or relocation.signature(source) != original.get('source_root_signature')
                or original.get('excluded_subtrees', [])):
            raise ValueError('original relocation source or scope differs')
        wal = main_index.with_name(main_index.name+'-wal')
        if wal.exists() and wal.stat().st_size:
            raise ValueError('the previous index still has a live WAL; preserve it')
        with closing(sqlite3.connect(main_index.as_uri()+'?mode=ro', uri=True)) as db:
            pending = db.execute("SELECT count(*) FROM files WHERE kind='file' AND state!='verified'").fetchone()[0]
            root = db.execute('SELECT kind,sig FROM files WHERE path=?', (subtree,)).fetchone()
            old_counts = _subtree_counts(db, subtree)
        if pending or root is None or root[0] != 'directory':
            raise ValueError('the old copy has unfinished files or an unknown subtree')
        plan = {'contract': CONTRACT, 'state': 'planned', 'source': str(source), 'destination': str(destination),
                'evidence': str(evidence), 'subtree': subtree, 'old_index_sha256': relocation.digest(main_index),
                'old_intent_sha256': hashlib.sha256(original_bytes).hexdigest(),
                'old_subtree_counts': list(old_counts), 'old_target_identity': relocation.signature(target)[:2],
                'started_at_epoch': time.time(), 'source_files_deleted': 0}
        if old_intent_path.exists():
            if old_intent_path.read_bytes() != original_bytes:
                raise ValueError('retained original intent differs')
        else:
            atomic_write_bytes(old_intent_path, original_bytes, durable=True, mode=0o600)
        _receipt(plan_path, plan)
    if plan.get('state') == 'complete':
        if (relocation.signature(source) != original['source_root_signature']
                or relocation.signature(origin) != plan['source_subtree_signature']
                or relocation.signature(target)[:2] != plan['replacement_identity']
                or relocation.signature(stage)[:2] != plan['old_target_identity']
                or relocation.digest(main_index, no_follow=True) != plan['updated_index_sha256']
                or relocation.digest(main_intent, no_follow=True) != plan['updated_intent_sha256']):
            raise ValueError('completed reconciliation no longer describes the current generation')
        return plan

    if plan['state'] == 'planned':
        _copy_exact(main_index, backup, plan['old_index_sha256'])
        replacement = relocation.copy(origin, stage, stage_evidence, workers=workers,
            preserve_symlinks=True, sync_batch_files=sync_batch_files)
        if not replacement['all_source_sha256_and_destination_readback_verified']:
            raise ValueError('replacement subtree lacks full independent readback')
        child_intent = json.loads((stage_evidence/'intent.json').read_bytes())
        if (relocation.signature(source) != original['source_root_signature']
                or relocation.signature(origin) != child_intent['source_root_signature']
                or relocation.signature(target)[:2] != plan['old_target_identity']
                or relocation.digest(main_index) != plan['old_index_sha256']):
            raise ValueError('source, target or original index changed before exchange')
        plan.update(state='prepared', source_subtree_signature=child_intent['source_root_signature'],
                    replacement_identity=relocation.signature(stage)[:2],
                    replacement_copy_result_sha256=relocation.digest(stage_evidence/'copy-result.json'),
                    replacement_index_sha256=relocation.digest(stage_evidence/'files.sqlite', no_follow=True),
                    replacement_entries=child_intent['entries'], replacement_files=child_intent['files'],
                    replacement_bytes=child_intent['logical_bytes'])
        _receipt(plan_path, plan)

    if plan['state'] == 'prepared':
        if relocation.signature(source) != original['source_root_signature'] or relocation.signature(origin) != plan['source_subtree_signature']:
            raise ValueError('source generation changed before exchange')
        stage_id, target_id = relocation.signature(stage)[:2], relocation.signature(target)[:2]
        if (stage_id, target_id) == (plan['replacement_identity'], plan['old_target_identity']):
            exchange_names(stage, target)
            relocation.sync_filesystem(destination)
        elif (stage_id, target_id) != (plan['old_target_identity'], plan['replacement_identity']):
            raise ValueError('retained and replacement subtree identities differ')
        plan.update(state='exchanged', exchanged_at_epoch=time.time())
        _receipt(plan_path, plan)

    if plan['state'] == 'exchanged':
        if (relocation.signature(target)[:2] != plan['replacement_identity']
                or relocation.signature(stage)[:2] != plan['old_target_identity']
                or relocation.signature(source) != original['source_root_signature']
                or relocation.signature(origin) != plan['source_subtree_signature']
                or relocation.digest(stage_evidence/'copy-result.json') != plan['replacement_copy_result_sha256']
                or relocation.digest(stage_evidence/'files.sqlite', no_follow=True) != plan['replacement_index_sha256']
                or relocation.digest(backup, no_follow=True) != plan['old_index_sha256']):
            raise ValueError('reconciliation evidence changed after exchange')
        if relocation.digest(main_index, no_follow=True) != plan['old_index_sha256']:
            raise ValueError('original evidence index changed before preparation')
        candidate = journal/('index-candidate-'+uuid.uuid4().hex+'.sqlite')
        _copy_exact(backup, candidate, plan['old_index_sha256'])
        child_index = stage_evidence/'files.sqlite'
        with closing(sqlite3.connect(candidate)) as db:
            db.execute('ATTACH DATABASE ? AS replacement', (str(child_index),))
            db.execute('BEGIN IMMEDIATE')
            root = db.execute('SELECT kind FROM files WHERE path=?', (subtree,)).fetchone()
            if root != ('directory',):
                raise ValueError('original indexed subtree is missing')
            db.execute('DELETE FROM files WHERE path >= ? AND path < ?', (subtree+'/', subtree+'0'))
            db.execute('UPDATE files SET sig=? WHERE path=?', (json.dumps(plan['source_subtree_signature']), subtree))
            db.execute("INSERT INTO files(path,kind,sig,sha,bytes,state) "
                       "SELECT ? || path,kind,sig,sha,bytes,state FROM replacement.files", (subtree+'/',))
            db.commit()
            checkpoint = db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
            if checkpoint[0] != 0:
                raise ValueError('updated evidence index could not be checkpointed')
        relocation.sync_filesystem(journal)
        plan.update(state='index_prepared', candidate_index=str(candidate),
                    candidate_index_sha256=relocation.digest(candidate, no_follow=True))
        _receipt(plan_path, plan)

    if plan['state'] == 'index_prepared':
        if (relocation.signature(target)[:2] != plan['replacement_identity']
                or relocation.signature(stage)[:2] != plan['old_target_identity']
                or relocation.signature(source) != original['source_root_signature']
                or relocation.signature(origin) != plan['source_subtree_signature']
                or relocation.digest(backup, no_follow=True) != plan['old_index_sha256']):
            raise ValueError('source or retained proof changed before index admission')
        candidate = Path(plan['candidate_index'])
        if not candidate.is_relative_to(journal) or candidate.parent != journal:
            raise ValueError('candidate index left the reconciliation journal')
        main_sha = relocation.digest(main_index, no_follow=True)
        if main_sha == plan['old_index_sha256']:
            if relocation.digest(candidate, no_follow=True) != plan['candidate_index_sha256']:
                raise ValueError('candidate index changed before admission')
            os.replace(candidate, main_index)
            relocation.sync_filesystem(evidence)
        elif main_sha != plan['candidate_index_sha256']:
            raise ValueError('evidence index has an unrecognized generation')
        old_entries, old_files, old_bytes = plan['old_subtree_counts']
        updated = dict(original)
        updated.update(entries=original['entries']-old_entries+plan['replacement_entries'],
                       files=original['files']-old_files+plan['replacement_files'],
                       logical_bytes=original['logical_bytes']-old_bytes+plan['replacement_bytes'])
        updated['source_reconciliations'] = [*original.get('source_reconciliations', []), {
            'subtree': subtree, 'journal': str(plan_path),
            'replacement_copy_result_sha256': plan['replacement_copy_result_sha256']}]
        _receipt(main_intent, updated)
        if relocation.signature(source) != original['source_root_signature'] or relocation.signature(origin) != plan['source_subtree_signature']:
            raise ValueError('source changed before final reconciliation receipt')
        plan.update(state='complete', updated_index_sha256=relocation.digest(main_index, no_follow=True),
                    updated_intent_sha256=relocation.digest(main_intent, no_follow=True),
                    retained_previous_payload=str(stage), retained_previous_index=str(backup),
                    completed_at_epoch=time.time(), full_relocation_still_requires_verification=True)
        _receipt(plan_path, plan)
    return plan
