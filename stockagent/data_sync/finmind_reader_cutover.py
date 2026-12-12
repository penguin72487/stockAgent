"""Finish the fixed US-minute reader cut on the original catalog owner's turn."""
from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import struct
import subprocess
import time

from downloader.artifact_io import atomic_write_json
from stockagent.data_sync import finmind_history_reader as history, packed_snapshots as packed
from stockagent.data_sync import provider_workspace as provider, transport_namespace_handoff as mounts
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_bytes
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.workspace_relocation import signature


CONTRACT = 'stockagent.finmind_local_reader_cutover.v1'


def document(path, limit=65536):
    return json.loads(read_stable_bytes(path, maximum=limit))


def accepted_head(operation, cold, old_sha, *, state=None):
    """A prepared object or a moving D head alone cannot authorize cutover."""
    from stockagent.data_sync.dataset_migration import MIGRATION_COMMIT_CONTRACT, _source_refresh_control_root

    row = document(operation/'progress.json', 32*1024**2)['datasets'].get(history.DATASET, {})
    if row.get('state') not in {'verified', 'migration_committed'} or row.get('manifest_sha256') == old_sha:
        return None
    if row['state'] == 'migration_committed':
        control = _source_refresh_control_root(operation, history.DATASET, row.get('freshness_refresh'))
        receipt = control/'migration-commits'/(history.DATASET+'.json')
        if row.get('migration_commit_receipt') != str(receipt):
            raise SnapshotError('FinMind cutover has no original catalog commit receipt')
        proof = document(receipt, 16*1024**2)
        if (proof.get('contract') != MIGRATION_COMMIT_CONTRACT
                or proof.get('encoded_members_present_at_expected_size') is not True):
            raise SnapshotError('FinMind encoded catalog closure differs')
    else:
        receipt = Path(row['recovery_receipt'])
        if not receipt.is_relative_to(operation) or receipt.name != history.DATASET+'.json':
            raise SnapshotError('FinMind fixed recovery receipt is outside the operation')
        proof = document(receipt, 16*1024**2)
        if proof.get('full_original_file_reconstruction_verified') is not True:
            raise SnapshotError('FinMind verified catalog row lacks its positive recovery')
    head = packed.resolve_latest_packed(cold, history.DATASET, require_objects=False)
    if (proof.get('dataset') != history.DATASET or proof.get('snapshot_id') != row.get('snapshot_id')
            or proof.get('manifest_sha256') != row.get('manifest_sha256')
            or head.manifest_sha256 != row['manifest_sha256'] or head.manifest['snapshot_id'] != row['snapshot_id']
            or proof.get('inventory_sha256') != head.manifest['archive']['inventory']['sha256']):
        return None
    if not history.carries_fixed_history(cold, head, old_sha, state=state, compare=state is not None):
        return None
    return {'snapshot_id': row['snapshot_id'], 'manifest_sha256': head.manifest_sha256,
            'receipt': str(receipt), 'inventory_sha256': proof['inventory_sha256']}


def underlay(entry, scopes):
    """Inspect E underneath the three C binds without touching a live mount."""
    destination = Path(entry['destination'])
    result = {}
    with mounts.prepared_tree(destination, ['ro']) as tree:
        device = os.fstat(tree).st_dev
        for scope in scopes:
            fd = os.open(scope, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY, dir_fd=tree)
            try:
                info = os.fstat(fd)
                if info.st_dev != device or os.listdir(fd):
                    raise SnapshotError('FinMind E reader mountpoint has unexpected contents')
                result[scope] = [info.st_dev, info.st_ino]
            finally:
                os.close(fd)
    return result


def configure_placement(entry, binding):
    """Persist the restart policy before removing any original read-only bind."""
    expected = [{'relative': scope, 'source': str(Path(entry['backup'])/scope), 'readonly': True}
                for scope in history.SCOPES]
    marker = provider.REGISTRY.parent/'finmind-cold-reader-v1.json'
    with packed._try_publication_lock(provider.REGISTRY.parent/'provider-placement.lock'):
        registry = provider.load()
        current = registry['providers']['finmind']
        if current.get('cold_history_reader') == binding and current.get('external_subtrees') == []:
            if document(marker) != binding:
                raise SnapshotError('FinMind persisted mount condition differs from its catalog handoff')
            return
        if (current != entry or {x['relative']: x for x in current['external_subtrees']}
                != {x['relative']: x for x in expected}):
            raise SnapshotError('FinMind placement changed before the reader handoff')
        for child in expected:
            path = Path(entry['alias'])/child['relative']
            unit = subprocess.check_output(['systemd-escape', '--path', '--suffix=mount', str(path)], text=True).strip()
            unit_path = Path('/etc/systemd/system')/unit
            text = read_stable_bytes(unit_path, maximum=16384).decode().splitlines()
            if ('What='+child['source'] not in text or 'Where='+str(path) not in text
                    or 'Options=bind,ro' not in text):
                raise SnapshotError('FinMind retained mount unit is owned by another placement')
            dropin = unit_path.with_name(unit+'.d')
            dropin.mkdir(mode=0o755, exist_ok=True)
            control = dropin/'90-finmind-cold-reader.conf'
            data = ('[Unit]\nConditionPathExists=!'+str(marker)+'\n').encode()
            if control.exists() and read_stable_bytes(control, maximum=4096) != data:
                raise SnapshotError('FinMind mount condition has another owner')
            atomic_write_bytes(control, data)
        if marker.exists() and document(marker) != binding:
            raise SnapshotError('FinMind prior reader cutover belongs to a different fixed scope')
        atomic_write_json(marker, binding, durable=True)
        subprocess.run(['systemctl', 'daemon-reload'], check=True, timeout=60)
        current.update(external_subtrees=[], cold_history_reader=binding)
        atomic_write_json(provider.REGISTRY, registry, durable=True)


_DETACH = """
import ctypes, json, os, sys
target, old, expected, apply = json.load(sys.stdin)
def identity():
    info = os.stat(target, follow_symlinks=False)
    return [info.st_dev, info.st_ino]
if identity() == expected:
    sys.exit(0)
if identity() != old or os.path.realpath(target) != target:
    raise RuntimeError('FinMind historical mount identity changed')
if apply:
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.umount2(os.fsencode(target), 8) != 0:
        raise OSError(ctypes.get_errno(), 'normal FinMind child unmount')
    if identity() != expected:
        raise RuntimeError('FinMind E mountpoint readback differs')
"""


def detach_scopes(entry, binding, *, apply):
    workspace = Path(entry['destination']).parents[3]
    roots = (Path(entry['alias']), Path(entry['destination']),
             Path('/mnt/wsl/stockagent-workspace')/Path(entry['destination']).relative_to(workspace))
    known = {str(Path(entry['backup'])/scope): scope for scope in history.SCOPES}
    count = 0
    for namespace, (process, records) in mounts.namespaces().items():
        for row in records:
            scope = known.get(row['root'])
            if scope is None:
                if any(row['root'].startswith(root+'/') for root in known):
                    raise SnapshotError('additional FinMind source submount still has a consumer')
                continue
            target = Path(row['target'])
            if target not in {root/scope for root in roots} or any(
                    item['parent'] == row['id'] for item in records):
                raise SnapshotError('unexpected FinMind mount alias or nested consumer')
            try:
                fd = os.open(process/'ns/mnt', os.O_RDONLY)
            except FileNotFoundError:
                continue
            try:
                if os.readlink('/proc/self/fd/'+str(fd)) != namespace:
                    raise BlockingIOError('FinMind namespace changed before readback')
                root_fd = os.open(process/'root', os.O_RDONLY | os.O_DIRECTORY)
                try:
                    if os.readlink(process/'ns/mnt') != namespace:
                        raise BlockingIOError('FinMind namespace root changed before readback')
                    subprocess.run(['nsenter', '--mount=/proc/self/fd/'+str(fd),
                        '--root=/proc/self/fd/'+str(root_fd), '--wd=/', '--', '/usr/bin/python3', '-c', _DETACH],
                        input=json.dumps([str(target), binding['C_roots'][scope], binding['E_roots'][scope], apply]),
                        pass_fds=(fd, root_fd), capture_output=True, text=True, check=True, timeout=15)
                    count += 1
                finally:
                    os.close(root_fd)
            finally:
                os.close(fd)
    return count


def reader_samples(cold, state, fixed, entry):
    alias = Path(entry['alias'])
    samples = []
    with history.open_index(cold, fixed, state/(fixed.manifest_sha256+'.json')) as (db, _):
        for scope in history.SCOPES:
            rows = db.execute('SELECT path,body FROM entries WHERE path>=? AND path<? ORDER BY path LIMIT 4096',
                              (scope+'/', scope+'0'))
            for member, raw in rows:
                row = json.loads(raw)
                if row['kind'] != 'file' or not 0 < row['size'] <= 16*1024**2:
                    continue
                sample = {'member': member, 'sha256': row['sha256']}
                if history.scope_for(member) == 'receipts':
                    relative = Path(member).relative_to('complement')
                    if (alias/'complement/working_incremental_v1'/relative).exists():
                        continue
                    data = read_stable_bytes(Path(entry['backup'])/member, maximum=16*1024**2)
                    receipt = json.loads(data)
                    if (hashlib.sha256(data).hexdigest() != row['sha256']
                            or receipt.get('dataset') != 'USStockPriceMinute'
                            or not all(isinstance(receipt.get(key),str) for key in ('data_id','partition','kind'))):
                        continue
                    sample['task'] = {key: receipt[key] for key in ('dataset','data_id','partition','kind')}
                samples.append(sample)
                break
            else:
                raise SnapshotError('FinMind reader lacks an unmoved canary for each frozen scope')
    return samples


def check_reader_layout(state, fixed, db, descriptor):
    path = state/'reader-layout.json'
    identity = {'contract':'stockagent.finmind_fixed_reader_layout.v1','manifest_sha256':fixed.manifest_sha256,
                'inventory_sha256':descriptor['inventory_sha256'],'index_generation':descriptor['index_generation']}
    try:
        existing = document(path)
    except FileNotFoundError:
        existing = {}
    if not all(existing.get(key) == value for key,value in identity.items()):
        scope = history.SCOPES[0]
        count, = db.execute("SELECT count(*) FROM entries WHERE path>=? AND path<? "
                            "AND path GLOB '*.parquet.manifest.json.parts/generation_*.json'",
                            (scope+'/',scope+'0')).fetchone()
        existing = {**identity,'partition_manifests':count,'observed_at_epoch':time.time()}
        atomic_write_json(path,existing,durable=True)
    if existing.get('partition_manifests') != 0:
        raise SnapshotError('FinMind historical partition manifests need their dependency reader before cutover')


_PROBE = """
from contextlib import ExitStack
import hashlib, json, os, subprocess, sys, tempfile
from pathlib import Path
q = json.load(sys.stdin)
root = Path(q['repo'])
os.chdir(root)
sys.path.insert(0,str(root))
if q['isolate']:
    empty = tempfile.TemporaryDirectory()
    for scope in q['scopes']:
        subprocess.run(['mount','--bind',empty.name,str(root/'data_finmind'/scope)],check=True)
alias = root/'data_finmind/complement'
if q['role'] == 'downloader':
    from downloader.download_finmind_complement import Task, _prior_receipt_bytes
    item, = (s for s in q['samples'] if 'task' in s)
    data = _prior_receipt_bytes(alias, Task(**item['task'], priority=0, state='complete'))
    if not data or hashlib.sha256(data).hexdigest() != item['sha256']:
        raise ValueError('original complement lookup failed')
    checked = 1
else:
    from stockagent.live.tw_research_provider_archive import _finmind_history_path
    with ExitStack() as reads:
        checked = 0
        for s in q['samples']:
            rel = Path(s['member']).relative_to('complement')
            try:
                path, version = _finmind_history_path(root, Path('data_finmind/complement'), str(rel), reads)
            except Exception:
                # Keep the public response sanitized. The local owner records
                # the underlying capacity/lease error to schedule a retry.
                from stockagent.data_sync.finmind_history_reader import open_retained_member
                with open_retained_member(alias, alias/rel):
                    pass
                raise
            if version != q['manifest_sha256'] or hashlib.sha256(path.read_bytes()).hexdigest() != s['sha256']:
                raise ValueError('research reader returned a different original')
            checked += 1
print(json.dumps({'checked':checked}))
"""


def probe_services(binding, *, isolate):
    reports = {}
    for role, unit, script in (('downloader', 'stockagent-finmind-complement.service', 'downloader.download_finmind_complement'),
                               ('research', 'stockagent-public-dashboards.service', 'scripts/serve_public_dashboards.py')):
        group = subprocess.check_output(['systemctl','show',unit,'-p','ControlGroup','--value'],text=True).strip()
        if not Path(group).is_absolute() or '..' in Path(group).parts or Path(group).name != unit:
            raise SnapshotError('FinMind deployed reader is not in its enrolled service cgroup')
        for number in (Path('/sys/fs/cgroup')/group.lstrip('/')/'cgroup.procs').read_text().split():
            proc = Path('/proc')/number
            try:
                argv = (proc/'cmdline').read_bytes().split(b'\0')
                program = os.readlink(proc/'exe')
            except FileNotFoundError:
                continue
            if Path(program).name.startswith('python') and any(os.fsdecode(arg).endswith(script) for arg in argv):
                break
        else:
            raise SnapshotError('FinMind deployed reader has no running Python owner')
        ns = os.open(proc/'ns/mnt', os.O_RDONLY)
        try:
            start = (proc/'stat').read_text().rsplit(') ',1)[1].split()[19]
            root_fd = os.open(proc/'root', os.O_RDONLY | os.O_DIRECTORY)
            try:
                args = ['nsenter','--mount=/proc/self/fd/'+str(ns),'--root=/proc/self/fd/'+str(root_fd),'--wd=/','--']
                if isolate:
                    args += ['unshare', '--mount', '--propagation', 'private', '--']
                result = subprocess.run([*args,program,'-c',_PROBE],
                    input=json.dumps({'role':role,'repo':str(provider.ROOT),'isolate':isolate,'scopes':list(history.SCOPES),
                                      'samples':binding['samples'],'manifest_sha256':binding['manifest_sha256']}),
                    text=True, capture_output=True, pass_fds=(ns,root_fd), timeout=120)
                if result.returncode:
                    details = result.stderr.strip().splitlines()
                    raise SnapshotError(role+' FinMind reader probe failed: '+(details[-1][:240] if details else 'no response'))
            finally:
                os.close(root_fd)
            count = json.loads(result.stdout.strip().splitlines()[-1])['checked']
            if (count != (1 if role == 'downloader' else len(history.SCOPES))
                    or os.stat(proc/'ns/mnt').st_ino != os.fstat(ns).st_ino
                    or (proc/'stat').read_text().rsplit(') ',1)[1].split()[19] != start):
                raise SnapshotError('FinMind reader identity changed during cutover probe')
            reports[role] = {'pid':int(number),'start_ticks':int(start),'checked':count}
        finally:
            os.close(ns)
    return reports


def check_anchor(cold, binding, fixed):
    if (binding.get('contract') != CONTRACT or binding.get('manifest_sha256') != fixed.manifest_sha256
            or binding.get('snapshot_id') != fixed.manifest['snapshot_id']
            or set(binding.get('C_roots', {})) != set(history.SCOPES)
            or set(binding.get('E_roots', {})) != set(history.SCOPES)):
        raise SnapshotError('FinMind persisted handoff does not match the fixed original')
    pin = packed.resolve_packed_pin(cold, history.reader_pin(), expected_dataset=history.DATASET, require_objects=False)
    if pin.manifest_sha256 != fixed.manifest_sha256:
        raise SnapshotError('FinMind reader pin changed after cutover')
    commit = binding['commit']
    # The daily head can advance many times after this one-time cutover.
    # The original commit receipt stays fixed; every newer head must carry
    # exactly the same historical scope from its predecessor.
    evidence = document(Path(commit['receipt']),16*1024**2)
    head = packed.resolve_latest_packed(cold, history.DATASET, require_objects=False)
    if (evidence.get('dataset') != history.DATASET
            or any(evidence.get(key) != commit[key] for key in ('snapshot_id','manifest_sha256','inventory_sha256'))
            or head.manifest_sha256 == fixed.manifest_sha256
            or not history.carries_fixed_history(cold, head, fixed.manifest_sha256)
            or head.manifest['snapshot_id'] == commit['snapshot_id'] and (
                head.manifest_sha256 != commit['manifest_sha256']
                or head.manifest['archive']['inventory']['sha256'] != commit['inventory_sha256'])):
        raise SnapshotError('FinMind committed version no longer matches the reader handoff')


def verify_deployed_readers(state, binding):
    readers = probe_services(binding, isolate=True)
    receipt = {'contract':'stockagent.finmind_deployed_reader_preflight.v1', 'observed_at_epoch':time.time(),
               'manifest_sha256':binding['manifest_sha256'], 'isolated_mounts':True,
               'readers':readers, 'reader_activated':False}
    atomic_write_json(state/'deployed-reader-preflight.json',receipt,durable=True)
    return receipt


def plan_wave(journal, index, entry, binding, cursor, proof_binding):
    backup = Path(entry['backup'])
    planned = []
    files = allocated = empty = 0
    # The production census has at most 330 originals in one symbol shard.
    # Bound journal size and reference checks across shards, keeping one
    # ordered cursor and one outstanding unlink intent across interruptions.
    query = ('SELECT scope,name,binding,proof_sha,witness,files,dirs,bytes,empty FROM shards '
             'WHERE (scope,name)>(?,?) ORDER BY scope,name LIMIT 96')
    for scope, shard, key, sha, witness, count, dirs, size, temporary in journal.execute(query, cursor['last']):
        saved = [witness,count,dirs,size,temporary]
        if (scope not in history.SCOPES or not re.fullmatch('[a-zA-Z0-9_-]{1,96}',shard)
                or key != proof_binding or sha != history._shard_receipt(key,scope,shard,saved)):
            raise SnapshotError('FinMind historical shard does not match its original comparison')
        root = backup/scope/shard
        if root.resolve(strict=True) != root or signature(backup/scope)[:2] != binding['C_roots'][scope]:
            raise SnapshotError('FinMind C scope was redirected')
        observed = hashlib.sha256()
        members = []
        for name, kind, stamp in history._shard_members(root):
            if stamp[0] != binding['C_roots'][scope][0] or kind not in ('file','directory'):
                raise SnapshotError('FinMind history contains a different filesystem or member kind')
            observed.update(os.fsencode(name)+b'\0')
            observed.update(struct.pack('>QQQQqqQQQ', *stamp))
            members.append([name, kind, stamp])
            if kind == 'file' and stamp[8] == 1:
                allocated += (root/name).lstat().st_blocks*512
        if observed.hexdigest() != witness:
            # A shared inode can legitimately lose another link in an earlier
            # wave. Reauthenticate this changed shard against the fixed D index.
            fresh = history._compare_shard(index, root, scope+'/'+shard, None)
            if list(fresh[1:5]) != saved[1:] or fresh[0] != observed.hexdigest():
                raise SnapshotError('FinMind C shard changed after the original comparison')
        planned.append({'scope':scope,'shard':shard,'members':members})
        files += count
        empty += temporary
        if files >= 16000:
            break
    if not planned:
        return None
    end = [planned[-1]['scope'],planned[-1]['shard']]
    return {'manifest_sha256': binding['manifest_sha256'], 'previous':cursor, 'shards':planned,
            'next':{'last':end,'files':cursor['files']+files,'allocated':cursor['allocated']+allocated,
                    'empty':cursor['empty']+empty}}


def apply_wave(plan, entry, binding, index):
    from stockagent.data_sync.materialized_cache import process_references_many
    from stockagent.data_sync.workspace_relocation import digest

    backup = Path(entry['backup'])
    paths, inodes = [], set()
    for shard in plan['shards']:
        scope, name = shard['scope'], shard['shard']
        if scope not in history.SCOPES or not re.fullmatch('[a-zA-Z0-9_-]{1,96}',name):
            raise SnapshotError('FinMind retirement intent has an invalid shard')
        if signature(backup/scope)[:2] != binding['C_roots'][scope]:
            raise SnapshotError('FinMind C root identity differs before reclaim')
        paths.append(backup/scope/name)
        inodes.update((s[0],s[1]) for _,_,s in shard['members'])
    if process_references_many(paths, inode_keys=inodes, include_current_process=False):
        raise BlockingIOError('FinMind historical C originals have live references')
    for shard, root in zip(plan['shards'], paths):
        # Descendants precede their directories. An absent name is resumable
        # only within this durable, fixed-version intent.
        for name, kind, before in reversed(shard['members']):
            if name:
                packed._safe_relative_path(name, 'FinMind retirement member')
            path = root/name if name else root
            if path.resolve(strict=False) != path:
                raise SnapshotError('FinMind retirement member has a redirected ancestor')
            try:
                current = signature(path)
            except FileNotFoundError:
                continue
            if current[:3] != before[:3]:
                raise SnapshotError('FinMind retirement member was replaced')
            if kind == 'directory' and stat.S_ISDIR(current[2]):
                path.rmdir()  # Extra names are retained and reported.
            elif kind == 'file' and stat.S_ISREG(current[2]):
                if current != before:
                    member = path.relative_to(backup).as_posix()
                    found = index.execute('SELECT body FROM entries WHERE path=?',(member,)).fetchone()
                    if (before[8] <= current[8] or current[3:5] != before[3:5] or found is None
                            or digest(path,no_follow=True) != json.loads(found[0]).get('sha256') or signature(path) != current):
                        raise SnapshotError('FinMind C file changed before retirement')
                path.unlink()
            else:
                raise SnapshotError('FinMind C member has an unsupported type')
    for scope in {shard['scope'] for shard in plan['shards']}:
        packed._fsync_directory(backup/scope)


def retire(cold, state, fixed, entry, binding, report, publish, *, seconds=45):
    anchor = binding['manifest_sha256']
    batch, position = state/'C-retirement-wave.json', state/'C-retirement-cursor.json'
    cursor = {'last':['',''],'files':0,'allocated':0,'empty':0}
    if position.exists():
        stored = document(position)
        if stored['manifest_sha256'] != anchor:
            raise SnapshotError('FinMind C cursor references another release')
        cursor = stored['cursor']
    deadline = time.monotonic()+seconds
    checkpoint = state/(anchor+'.C-shards-v1.sqlite')
    total = sum(row['files'] for row in report['scoped_C_reconstruction'].values())
    if checkpoint.resolve(strict=True) != checkpoint or checkpoint.stat().st_uid != os.geteuid():
        raise SnapshotError('FinMind C shard index is redirected')
    with (closing(sqlite3.connect(checkpoint.as_uri()+'?mode=ro', uri=True)) as original,
          history.open_index(cold, fixed, state/(anchor+'.json')) as (index, descriptor)):
        proof_binding = history.shard_binding(descriptor,entry['alias'],binding['comparison_boot_id'])
        while True:
            fields = {'reader_activated':True, 'source_files_reclaimed':cursor['files'],
                      'files_completed':cursor['files'], 'files_total':total,
                      'source_unlinked_allocated_bytes':cursor['allocated'],'empty_staging_reclaimed':cursor['empty']}
            publish('retiring_finmind_history_C', **fields)
            if batch.exists():
                plan = document(batch, 32*1024**2)
                if plan['manifest_sha256'] != anchor:
                    raise SnapshotError('FinMind C retirement intent changed its fixed original')
                if plan['next'] == cursor:
                    batch.unlink()
                    continue
                if plan['previous'] != cursor:
                    raise SnapshotError('FinMind C retirement intent does not follow the saved cursor')
            else:
                plan = plan_wave(original,index,entry,binding,cursor,proof_binding)
                if plan is None:
                    if cursor['files'] != total or any(os.listdir(Path(entry['backup'])/s) for s in history.SCOPES):
                        raise SnapshotError('FinMind C cursor does not cover all original names')
                    publish('C_history_retired', retirement_complete=True, **fields)
                    return
                encoded = json.dumps(plan,separators=(',',':')).encode()
                if len(encoded) > 32*1024**2:
                    raise SnapshotError('FinMind bounded retirement wave exceeds its durable journal size')
                with history.reserve_E(state,len(encoded)+65536,retirement_wave=True):
                    atomic_write_bytes(batch,encoded,durable=True,mode=0o600)
            apply_wave(plan,entry,binding,index)
            cursor = plan['next']
            atomic_write_json(position,{'manifest_sha256':anchor,'cursor':cursor},durable=True)
            batch.unlink()
            if time.monotonic() >= deadline:
                publish('retiring_finmind_history_C', **{**fields,'files_completed':cursor['files'],
                    'source_files_reclaimed':cursor['files'],'source_unlinked_allocated_bytes':cursor['allocated'],
                    'empty_staging_reclaimed':cursor['empty']})
                return


def advance(operation, cold, state, previous):
    """Resume from durable boundaries after the anchored D catalog commit."""
    from scripts.prepare_finmind_cold_history import _fixed_handoff_already_prepared, prepare_reader_handoff

    intent = state/'reader-cutover.json'
    if previous.get('phase') == 'C_history_retired' and previous.get('retirement_complete') is True:
        return previous
    commit = None
    if not intent.exists():
        commit = accepted_head(operation, cold, previous['manifest_sha256'], state=state)
        if commit is None:
            return None
    with packed._try_publication_lock(state/'owner.lock'):
        report = document(state/'progress.json')
        fixed = packed.resolve_packed_pin(cold,history.reader_pin(),expected_dataset=history.DATASET,require_objects=False)
        if fixed.manifest_sha256 != report['manifest_sha256']:
            raise SnapshotError('FinMind current comparison and retained reader pin differ')
        entry = provider.load()['providers']['finmind']
        def publish(phase, **updates):
            for key in ('cutover_blocker','cutover_error_type','cutover_error'):
                report.pop(key,None)
            report.update(phase=phase,observed_at_epoch=time.time(),next_check_seconds=60,**updates)
            atomic_write_json(state/'progress.json',report,durable=True)
        reason = 'finmind_cutover_consumer'
        try:
            if not intent.exists():
                if not _fixed_handoff_already_prepared(cold,state,{**report,'phase':'waiting_reader_cutover'}):
                    raise SnapshotError('FinMind original C scope changed after reader preflight')
                preflight = prepare_reader_handoff(cold,state,report,entry)
                publish('checking_finmind_readers')
                binding = {'contract':CONTRACT,'snapshot_id':fixed.manifest['snapshot_id'],
                           'manifest_sha256':fixed.manifest_sha256,'commit':commit,
                           'comparison_boot_id':preflight['comparison_boot_id'],
                           'C_roots':{scope:signature(Path(entry['backup'])/scope)[:2] for scope in history.SCOPES},
                           'E_roots':underlay(entry,history.SCOPES),'samples':reader_samples(cold,state,fixed,entry)}
                # Checkpoint provenance before changing any live reader.
                with (history.open_index(cold,fixed,state/(fixed.manifest_sha256+'.json')) as (index, descriptor),
                      closing(sqlite3.connect((state/(fixed.manifest_sha256+'.C-shards-v1.sqlite')).as_uri()
                                               +'?mode=ro',uri=True)) as shards):
                    key = history.shard_binding(descriptor,entry['alias'],binding['comparison_boot_id'])
                    if shards.execute('SELECT DISTINCT binding FROM shards LIMIT 2').fetchall() != [(key,)]:
                        raise SnapshotError('FinMind shard comparison generation differs before cutover')
                    check_reader_layout(state,fixed,index,descriptor)
                verify_deployed_readers(state,binding)
                reason = 'finmind_cutover_namespace'
                detach_scopes(entry,binding,apply=False)
                atomic_write_json(intent,binding,durable=True)
            else:
                binding = document(intent)
            check_anchor(cold,binding,fixed)
            reason = 'finmind_cutover_namespace'
            accepted = state/'reader-live.json'
            if not accepted.exists():
                publish('switching_finmind_readers')
                relocation_owner = provider.REGISTRY.parent/provider.GENERATION/'owner.lock'
                with packed._try_publication_lock(relocation_owner):
                    configure_placement(entry,binding)
                    detach_scopes(entry,binding,apply=True)
            if detach_scopes(entry,binding,apply=False):
                raise BlockingIOError('FinMind retained mount is still visible to a reader')
            active = provider.load()['providers']['finmind']
            if active.get('cold_history_reader') != binding:
                raise SnapshotError('FinMind runtime placement differs from its cutover intent')
            provider.check_entry('finmind',active)
            if any(signature(Path(active['alias'])/s)[:2] != binding['E_roots'][s] for s in history.SCOPES):
                raise SnapshotError('FinMind E reader alias differs from its preflighted directory')
            reason = 'finmind_cutover_consumer'
            if not accepted.exists():
                publish('verifying_finmind_readers')
                live = probe_services(binding,isolate=False)
                atomic_write_json(accepted,{'contract':CONTRACT,'manifest_sha256':fixed.manifest_sha256,
                    'commit':binding['commit'],'readers':live,'observed_at_epoch':time.time()},durable=True)
            proof = document(accepted)
            readers = proof.get('readers',{})
            if (proof.get('contract') != CONTRACT or proof.get('manifest_sha256') != fixed.manifest_sha256
                    or proof.get('commit') != binding['commit'] or set(readers) != {'research','downloader'}
                    or any(readers[key].get('checked') != count or not readers[key].get('start_ticks')
                           for key,count in (('research',len(history.SCOPES)),('downloader',1)))):
                raise SnapshotError('FinMind post-cutover reader proof differs')
            reason = 'finmind_cutover_reference'
            with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock',shared=True):
                check_anchor(cold,binding,fixed)
                # Check installed encoded lengths under the retention lease,
                # then unlink only this bounded C wave. No payload restore.
                packed._validate_object_presence(cold,fixed.manifest)
                retire(cold,state,fixed,active,binding,report,publish)
        except (OSError, SnapshotError, ValueError, sqlite3.Error, subprocess.SubprocessError) as exc:
            publish(report['phase'],cutover_blocker=reason,cutover_error_type=type(exc).__name__,
                    cutover_error=str(exc)[:480])
        return report
