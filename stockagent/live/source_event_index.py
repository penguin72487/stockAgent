"""Read-only source observer: local filesystem events -> authenticated deltas.

Initial enrollment is explicit. Loss of the kernel queue invalidates the epoch;
normal consumers must defer rather than fall back to a global filesystem scan.
The source files are never changed. SQLite owns only this replaceable index.
"""
from __future__ import annotations

from collections import Counter,defaultdict
from dataclasses import dataclass
from functools import cached_property
import ctypes
import errno
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import stat
import struct
import time
from uuid import uuid4

from stockagent import private_json
from stockagent.live.incremental_proof_map import ProofMap,ProofError,install
from stockagent.live.source_event_matching import compile_selector
from stockagent.live.source_event_pump import EventPump
from stockagent.live.source_event_mounts import MountGuard, bindings as mount_bindings
from stockagent.live.source_process_mappings import shared_file_mappings

POLICY='local-source-events-v1'
_MODIFY=2;_ATTRIB=4;_CLOSE_WRITE=8;_MOVED_FROM=64;_MOVED_TO=128
_OPEN=32
_CREATE=256;_DELETE=512;_DELETE_SELF=1024;_MOVE_SELF=2048
_UNMOUNT=8192;_OVERFLOW=16384;_IGNORED=32768;_ISDIR=0x40000000
_MASK=_MODIFY|_ATTRIB|_CLOSE_WRITE|_MOVED_FROM|_MOVED_TO|_CREATE|_DELETE|_DELETE_SELF|_MOVE_SELF|_UNMOUNT


class SourceProofUnavailable(ValueError):pass


class SourceSnapshotTimeout(TimeoutError):
    def __init__(self, phase, elapsed):
        self.phase, self.elapsed = phase, elapsed
        super().__init__(f"source observer timeout in {phase} after {elapsed:.3f}s")


def _encode(value):return private_json.compact_sorted_bytes(value)
def _sha(value):return hashlib.sha256(value).hexdigest()
def file_identity(info):return [info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns]
def _value_digest(owner,path,body):return _sha(_encode([owner,path])+body)
def _process_identity():return [os.getpid(),Path('/proc/self/stat').read_text().rsplit(')',1)[1].split()[19]]
IMPLEMENTATION=_sha(b''.join(Path(__file__).with_name(name).read_bytes() for name in (
    'source_event_index.py','source_event_matching.py','source_event_pump.py','source_event_mounts.py','source_event_scopes.py',
    'source_process_mappings.py')))
# This predecessor emits the same authenticated rows, roots and causal
# barrier protocol. Preserve the active writer during qualification changes.
QUALIFICATION_PREDECESSOR='57eaec66557cd098d922370b4e38fd48faab205279722192ac9683c4651df65a'
# This exact writer predates the client-only deadline in SourceFrame.live.
# Its observer, source identity, and snapshot/ack protocol are identical.
READER_DEADLINE_PREDECESSOR='59cb380ea31e608dbee3dd4bebf341f133c5db6295659a0252b4c264be60cfcf'
# The exact 11/29 active writer uses the original unbounded pump. Its
# authenticated database and pin exchange remain readable during adoption.
UNBOUNDED_PUMP_PREDECESSOR='e4241d055dd6b119478cf6064bcc39db95e3250029f3f75cd8c9d77f8c396a5a'
DESCRIPTOR_STAT_PREDECESSOR='d8d15d1002144e2e488927da70d2d23f1d2ae9f15aaec299b8069d6dd3ddd49c'
PARTITION_ENROLLMENT_PREDECESSOR='f9a9ee2c21520dfe6f454e94d9ff1f9ed1c5ec9c828653698d8ec7e0c1429125'
COMPATIBLE_IMPLEMENTATIONS=frozenset((IMPLEMENTATION,QUALIFICATION_PREDECESSOR,
    READER_DEADLINE_PREDECESSOR,UNBOUNDED_PUMP_PREDECESSOR,DESCRIPTOR_STAT_PREDECESSOR,
    PARTITION_ENROLLMENT_PREDECESSOR))


def _descriptor_stat(path):
    """Try a pinned descriptor if WSL cannot stat a procfs link on its first lookup."""
    try:
        return os.stat(path)
    except OSError as error:
        if error.errno != errno.ENODEV:
            raise
    handle = os.open(path, os.O_PATH | os.O_CLOEXEC)
    try:
        return os.fstat(handle)
    finally:
        os.close(handle)
APPLICATION_ID=0x53415345


def _local_filesystem(path):
    target=str(Path(path).resolve());matches=[]
    for line in Path('/proc/self/mountinfo').read_text().splitlines():
        left,right=line.split(' - ',1);mount=left.split()[4]
        mount=re.sub(r'\\([0-7]{3})',lambda m:chr(int(m[1],8)),mount)
        if target==mount or target.startswith(mount.rstrip('/')+'/'):matches.append((len(mount),right.split()[0]))
    if not matches or max(matches)[1] not in ('ext4','xfs','btrfs','tmpfs','overlay'):
        raise SourceProofUnavailable('filesystem has no qualified local event coverage: '+target)


def _root_identity(path):
    try:
        info=path.stat();return [info.st_dev,info.st_ino]
    except FileNotFoundError:return None


def declared_dependencies(path):
    """Watch untrusted declarations before accepting any canonical proof."""
    # A selected regular file already has its own inode watch and a watched
    # logical parent. Resolving every ordinary file below a directory alias
    # adds duplicate dependencies/watches without covering another mutation.
    if path.name.endswith('.parquet.source.json'):
        from stockagent.data.partitioned_parquet import resolve_source,_manifest_location,MAX_MANIFEST_BYTES
        logical = path.with_name(path.name.removesuffix('.source.json'))
        dependencies = [str(logical)]
        try:
            source = resolve_source(logical)
            dependencies.append(str(source))
            base,namespace,_digest = _manifest_location(source)
            with source.open('rb') as stream:
                raw = stream.read(MAX_MANIFEST_BYTES+1)
            if len(raw) <= MAX_MANIFEST_BYTES:
                for row in private_json.loads(raw).get('members',[]):
                    relative = row.get('path')
                    if (isinstance(relative,str) and relative.startswith(namespace+'/')
                            and not Path(relative).is_absolute() and '..' not in Path(relative).parts):
                        dependencies.append(str(base/relative))
        except (OSError,ValueError,TypeError,KeyError,AttributeError):
            pass
        return list(dict.fromkeys(dependencies))
    if not path.name.endswith('.parquet.manifest.json') and not path.is_symlink():return []
    target=path.resolve(strict=False);dependencies=[]
    if target!=path:dependencies.append(str(target))
    if target.name.endswith('.parquet.manifest.json'):
        from stockagent.data.partitioned_parquet import MAX_MANIFEST_BYTES
        sibling=target.with_name(target.name.removesuffix('.manifest.json'))
        dependencies.append(str(sibling))
        if sibling.is_symlink():dependencies.append(str(sibling.resolve(strict=False)))
        try:
            with target.open('rb') as stream:raw=stream.read(MAX_MANIFEST_BYTES+1)
            if len(raw)>MAX_MANIFEST_BYTES:return dependencies
            value=private_json.loads(raw);namespace=target.name+'.parts/'
            for row in value.get('members',[]):
                relative=row.get('path')
                if isinstance(relative,str) and relative.startswith(namespace) and '..' not in Path(relative).parts:
                    dependencies.append(str(target.parent/relative))
        except (OSError,ValueError,TypeError,AttributeError):pass
    return list(dict.fromkeys(dependencies))


def resolve_identity(path, *, witness=None):
    from stockagent.live.data_monitor_inventory import _source_file_identity,_partition_snapshot_scope
    before=path.stat();dependencies=declared_dependencies(path)
    with _partition_snapshot_scope():identity=_source_file_identity(path,before,witness=witness)
    if file_identity(path.stat())!=identity[:5]:raise SourceProofUnavailable('source changed during enrollment')
    return identity,dependencies


@dataclass(frozen=True)
class RetainedPartitionWitness:
    fingerprint: str

    def matches(self, source):
        from stockagent.live.data_monitor_inventory import partition_fingerprint
        return source.manifest is not None and partition_fingerprint(source) == self.fingerprint

    def record(self, source):
        pass  # The complete validated fingerprint is committed in the original source leaf.


@dataclass(frozen=True)
class SourceRule:
    owner:str
    pattern:str
    kind:str='pattern'  # flat, flatfiles, pattern (logical aliases), raw, exact

    def __post_init__(self):
        if self.kind not in ('flat','flatfiles','pattern','raw','exact','declared') or not Path(self.pattern).is_absolute():
            raise ValueError('invalid source selector')

    @cached_property
    def prefix(self):
        parts=Path(self.pattern).parts;fixed=[]
        for part in parts:
            if any(c in part for c in '*?['):break
            fixed.append(part)
        if len(fixed)==len(parts):fixed.pop()
        return Path(*fixed)

    def matches(self,path):
        if self.kind=='declared':return str(path)==self.pattern
        return compile_selector(self.pattern,self.kind)(str(path))

    @staticmethod
    def _match_parts(path,pattern):
        if not pattern:return not path
        if pattern[0]=='**':return any(SourceRule._match_parts(path[i:],pattern[1:]) for i in range(len(path)+1))
        return bool(path) and fnmatch.fnmatchcase(path[0],pattern[0]) and SourceRule._match_parts(path[1:],pattern[1:])

    def includes_directory(self,path):
        # Prefix matching bounds watch discovery to potentially matching trees.
        parts,pattern=path.parts,Path(self.pattern).parts
        def prefix(a,b):
            if not a:return True
            if not b:return False
            if b[0]=='**':return True
            return fnmatch.fnmatchcase(a[0],b[0]) and prefix(a[1:],b[1:])
        return prefix(parts,pattern[:-1])

    def follows_directory_symlink(self,path):
        # Path.glob follows a directory matched by a literal or '*', while
        # '**' recursion does not descend through a directory symlink. The
        # current (last) component must therefore be consumed outside '**'.
        parts,pattern=path.parts,Path(self.pattern).parts[:-1]
        def prefix(i,j):
            if i==len(parts):return True
            if j==len(pattern):return False
            if pattern[j]=='**':
                return prefix(i,j+1) or i<len(parts)-1 and prefix(i+1,j)
            return fnmatch.fnmatchcase(parts[i],pattern[j]) and prefix(i+1,j+1)
        return prefix(0,0)


def inventory_rules(root):
    """The existing source universe; initial parity is checked independently."""
    from stockagent.live import data_monitor_inventory as inv
    root=Path(root);base=root/'data_tw_public'
    result=[SourceRule('tw-public:'+name,str(base/(name+'.parquet')),'exact')
            for name in inv.tw_public_inventory_names(root)]
    for name in ('cbc_overnight_official_pages','cbc_usdtwd_annual_pages','mof_macro_release_dates','mof_trade_release_values','mof_original_release_archive'):
        result.append(SourceRule('tw-public:'+name,str(base/'supplemental'/(name+'.parquet')),'exact'))
    result.extend((
        SourceRule('tw-public:provisional_macro_feature_events',str(root/'artifacts/data_quality/tw_public_provisional_macro/events.parquet'),'exact'),
        SourceRule('tw-public:mops_xbrl_quarterly',str(base/'mops_xbrl/normalized/*/*/*/facts.parquet'),'raw'),
        SourceRule('group:tw-minute-train',str(root/'data_tw_minute/research_dataset/trade_date=*/data.parquet'),'raw'),
        SourceRule('group:tw-microstructure-train',str(root/'data_tw_microstructure/hft_dataset/trade_date=*/data.parquet'),'raw')))
    for exchange in inv._CRYPTO_EXCHANGES:
        result.append(SourceRule('group:'+exchange,str(root/f'data_{exchange}/1m/*_features.parquet'),'flat'))
    for asset in inv._YAHOO_CLASSES:
        result.append(SourceRule('yahoo:'+asset,str(root/f'data_yahoo/{asset}/*_features.parquet'),'flat'))
    for group,directory in (('forex-frankfurter','data_forex_frankfurter'),('coinmetrics-community','data_coinmetrics_community/assets')):
        result.append(SourceRule('group:'+group,str(root/directory/'*_features.parquet'),'flat'))
    for family,(_,_,pattern,_) in inv.PHYSICAL_FAMILIES.items():
        kind='flatfiles' if pattern.endswith('/*_features.parquet') and pattern.count('*')==1 else 'pattern'
        result.append(SourceRule('physical:'+family,str(root/pattern),kind))
    return result


class SourceObserver:
    def __init__(self,database,rules,*,reconcile=False,repository=None):
        if repository is not None:
            repository=str(Path(repository).absolute())
        self.database=Path(database);self.rules=tuple(rules);self.epoch=uuid4().hex
        self.metrics={};self.closed=False;self.valid=True;self.watches={};self.ignored=set()
        self.dependencies=defaultdict(set);self.path_watches={}
        self.path_dependencies={};self.dependency_dirs=Counter()
        self.directory_aliases=set()
        self.watch_identities={};self.pending_paths=set();self.collected_events=0
        self.dirty_dependencies=set()
        self.active_writers=set();self.recent_writes=set()
        self.process_proof_dirty=True;self.potential_mappings=set()
        self.unobserved_descriptors=0
        self.unsettled=set()
        if len({r.owner for r in rules})!=len(rules):raise ValueError('duplicate source owner')
        self.database.parent.mkdir(parents=True,exist_ok=True)
        existing=self.database.exists()
        if existing and not reconcile:raise SourceProofUnavailable('observer queue lost; explicit reconciliation required')
        if existing:
            info=self.database.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022:
                raise SourceProofUnavailable('untrusted source index')
        self.libc=ctypes.CDLL(None,use_errno=True)
        self.fd=self.libc.inotify_init1(os.O_NONBLOCK|os.O_CLOEXEC)
        if self.fd<0:raise OSError(ctypes.get_errno(),os.strerror(ctypes.get_errno()))
        self.pump=EventPump(self.fd)
        self.connection=sqlite3.connect(self.database,timeout=30.)
        os.chmod(self.database,0o600)
        try:
            application=self.connection.execute('PRAGMA application_id').fetchone()[0]
            if existing and application!=APPLICATION_ID:raise SourceProofUnavailable('unknown source index owner')
            if not existing:self.connection.execute(f'PRAGMA application_id={APPLICATION_ID}')
            self.connection.execute('PRAGMA journal_mode=WAL');self.connection.execute('PRAGMA synchronous=FULL')
            option=getattr(sqlite3,'SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE',None)
            if option is not None and hasattr(self.connection,'setconfig'):
                # A stopping observer must not wait for unrelated read frames
                # to release a WAL snapshot. FULL commits and automatic WAL
                # checkpoints retain durability; the invalid head is durable.
                self.connection.setconfig(option,True)
            install(self.connection)
            self.connection.executescript('''
                CREATE TABLE IF NOT EXISTS source_head(id INTEGER PRIMARY KEY,body BLOB,sha256 TEXT);
                CREATE TABLE IF NOT EXISTS source_owners(owner TEXT PRIMARY KEY,root TEXT,n INTEGER,sha256 TEXT) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS source_files(owner TEXT,path TEXT,sort_key BLOB,body BLOB,sha256 TEXT,PRIMARY KEY(owner,path)) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS source_path ON source_files(path,owner);
                CREATE TABLE IF NOT EXISTS source_inodes(path TEXT PRIMARY KEY,dev INTEGER,ino INTEGER) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS source_inode ON source_inodes(dev,ino);
                CREATE TABLE IF NOT EXISTS source_dependencies(parent TEXT,path TEXT,dev INTEGER,ino INTEGER,PRIMARY KEY(parent,path)) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS source_dependency_inode ON source_dependencies(dev,ino);
                CREATE INDEX IF NOT EXISTS source_dependency_path ON source_dependencies(path);
                CREATE TABLE IF NOT EXISTS source_mmap_taints(path TEXT PRIMARY KEY,dev INTEGER,ino INTEGER) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS source_events(seq INTEGER PRIMARY KEY,owner TEXT,path TEXT,previous TEXT,digest TEXT);
                CREATE TABLE IF NOT EXISTS source_cursors(name TEXT PRIMARY KEY,epoch TEXT,seq INTEGER) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS source_epochs(epoch TEXT PRIMARY KEY,body BLOB,sha256 TEXT) WITHOUT ROWID;
            ''')
            previous=None;reuse_index=False
            rules_digest=_sha(_encode([dict(owner=r.owner,pattern=r.pattern,kind=r.kind) for r in self.rules]))
            if existing:
                # Evidence of the previous epoch remains in this small record;
                # payload/source files and their original receipts are untouched.
                old=self.connection.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
                self.previous_head=list(old) if old else None
                if old:
                    if _sha(old[0])!=old[1]:raise SourceProofUnavailable('previous source checkpoint corrupt')
                    previous=private_json.loads(old[0])
                    self.connection.execute('INSERT OR IGNORE INTO source_epochs VALUES(?,?,?)',
                        (str(time.time_ns()),*old))
                # Queue loss still requires a fresh source census and new
                # watches. It does not require rewriting unchanged, authenticated
                # metadata. Derived dependencies are rebuilt from fresh sources.
                reuse_index=bool(previous and previous.get('policy')==POLICY
                                 and previous.get('rules')==rules_digest
                                 and previous.get('implementation') in COMPATIBLE_IMPLEMENTATIONS)
                discarded=('source_dependencies','source_events','source_cursors') if reuse_index else (
                    'source_owners','source_files','source_inodes','source_dependencies','source_events','source_cursors')
                for table in discarded:
                    self.connection.execute('DELETE FROM '+table)
                if not reuse_index:
                    self.connection.execute("DELETE FROM incremental_proof_nodes WHERE namespace='source.owners' OR namespace LIKE 'source.files:%'")
            if previous is not None:
                bound_repository=previous.get('repository')
                if repository is not None and bound_repository not in (None,repository):
                    raise SourceProofUnavailable('source repository differs from retained epoch')
                if bound_repository is None and repository is not None:
                    # Older cold enrollments wrote the first head before main
                    # could attach its explicit repository. Bind that missing
                    # value only for an unfinished epoch; SourceScopes still
                    # authenticates every retained prefix against this root.
                    if (previous.get('scopes',[None,0])[1] and not (
                            previous.get('valid') is False and previous.get('reason')=='enrolling'
                            and previous.get('sequence')==0)):
                        raise SourceProofUnavailable('retained source repository binding missing')
                    previous={**previous,'repository':repository}
                repository=repository or bound_repository
            from stockagent.live.source_event_scopes import SourceScopes
            self.scopes=SourceScopes(self,previous)
            # Cold recovery verifies membership and source identities below.
            # Decoding supports both physical node encodings; recompressing
            # every retained proof on every boot adds no source evidence.
            # Lossless physical repacking belongs to compact_monitor_proof_index.
            self.head=dict(policy=POLICY,epoch=self.epoch,sequence=0,valid=False,reason='enrolling',
                observer=_process_identity(),rules=rules_digest,observed_at_ns=0,
                journal_root=_sha(self.epoch.encode()),implementation=IMPLEMENTATION)
            if repository is not None:self.head['repository']=repository
            self.head['owner_order']=[r.owner for r in self.rules]+self.scopes.names
            self.head['auxiliary_owners']=self.scopes.names;self.head['scopes']=self.scopes.checkpoint
            self.mount_guard=MountGuard()
            if reuse_index:
                self.owner_proof=ProofMap(self.connection,'source.owners',root=previous['owners'][0],
                                          size=previous['owners'][1],storage='zlib')
                owners=self.connection.execute('SELECT owner,root,n,sha256 FROM source_owners').fetchall()
                expected=self.owner_proof.get_many([row[0] for row in owners])
                if (len(owners)!=self.owner_proof.size or {row[0] for row in owners}!=set(self.head['owner_order'])):
                    raise SourceProofUnavailable('previous source owner membership corrupt')
                self.owner_states={}
                for owner,root,n,digest in owners:
                    if digest!=expected[owner] or digest!=_sha(_encode([root,n])):
                        raise SourceProofUnavailable('previous source owner proof corrupt')
                    self.owner_states[owner]=ProofMap(self.connection,'source.files:'+owner,root=root,size=n,storage='zlib')
            else:
                self.owner_proof=ProofMap(self.connection,'source.owners',storage='zlib')
                self.owner_states={r.owner:ProofMap(self.connection,'source.files:'+r.owner,storage='zlib') for r in self.rules}
                self.owner_states.update({owner:ProofMap(self.connection,'source.files:'+owner,storage='zlib') for owner in self.scopes.names})
            self._save_head();self.connection.commit()
            self.metrics=dict(identities_read=0,directories_walked=0,events=0,
                source_rows_written=0,source_rows_deleted=0,source_rows_revalidated=0)
            # Include former names so removals during downtime are reconciled,
            # including a missing directory and plain/manifest replacement.
            candidates=({row[0] for row in self.connection.execute('SELECT DISTINCT path FROM source_files')}
                        if reuse_index else set())
            prefixes=sorted({r.prefix for r in self.rules},key=lambda p:len(p.parts))
            minimal=[]
            for prefix in prefixes:
                if any(prefix==p or p in prefix.parents for p in minimal):continue
                minimal.append(prefix)
            self.prefixes=minimal
            self.root_identities={str(prefix):_root_identity(prefix) for prefix in minimal}
            self.scope_root_identities={str(prefix):_root_identity(prefix) for prefix in self.scopes.prefixes}
            from stockagent.data.partitioned_parquet import implementation_identity
            from stockagent.live.source_event_bootstrap import RECOVERABLE_QUEUE_LOSS, boot_id
            paths = [*minimal, *self.scopes.prefixes]
            mount_scopes = [*paths, *(path.resolve() for path in paths)]
            context = _sha(_encode([boot_id(), os.readlink('/proc/self/ns/mnt'),
                mount_bindings(self.mount_guard.raw, mount_scopes), self.root_identities,
                self.scope_root_identities, implementation_identity()]))
            self.head['partition_proof_context'] = context
            self.retained_partition_proofs = bool(reuse_index and previous.get('partition_proof_context') == context
                and (previous.get('valid') is True or previous.get('reason') in RECOVERABLE_QUEUE_LOSS))
            for prefix in minimal:
                _local_filesystem(prefix)
                self._walk(prefix,candidates)
            for owner in self.scopes.names:
                directories=set()
                for path in self.scopes.members(owner):self.scopes.watch_path(path,directories=directories);candidates.add(path)
            self._apply(candidates,enrolling=True)
            if reuse_index:
                counts=dict(self.connection.execute('SELECT owner,COUNT(*) FROM source_files GROUP BY owner'))
                if any(counts.get(owner,0)!=proof.size for owner,proof in self.owner_states.items()):
                    raise SourceProofUnavailable('previous source member coverage corrupt')
                self.connection.execute('DELETE FROM source_inodes WHERE NOT EXISTS('
                    'SELECT 1 FROM source_files WHERE source_files.path=source_inodes.path)')
            self._drain()
            self.head.update(valid=True,reason=None)
            self._save_head();self.connection.commit()
            self._release_proofs()
            candidates.clear()
            # The completed cold transaction can leave a full duplicate in
            # the WAL indefinitely. No socket consumer is admitted yet. A
            # pinned external reader retains its WAL; never force that reader.
            timeout=self.connection.execute('PRAGMA busy_timeout').fetchone()[0]
            try:
                self.connection.execute('PRAGMA busy_timeout=0')
                self.metrics['enrollment_wal_checkpoint']=list(self.connection.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone())
            finally:self.connection.execute(f'PRAGMA busy_timeout={timeout}')
            self._release_enrollment_heap()
            self.enrollment_cost=dict(wal_checkpoint=self.metrics.get('enrollment_wal_checkpoint'),
                heap_release=self.metrics.get('enrollment_heap_release'),source_index_reused=reuse_index,
                **{key:self.metrics[key] for key in ('source_rows_written','source_rows_deleted','source_rows_revalidated')})
        except BaseException:
            self.connection.rollback();self.connection.close();self.pump.close();os.close(self.fd);self.closed=True;raise

    def __enter__(self):return self
    def __exit__(self,*args):self.close()

    def _release_enrollment_heap(self):
        """Return freed bulk-build buffers after the one-time enrollment.

        Live watches and proof state remain owned by this observer. No normal
        delta trims the allocator, and no process memory ceiling is imposed.
        """
        trim=getattr(self.libc,'malloc_trim',None)
        if trim is None:
            self.metrics['enrollment_heap_release']={'supported':False};return
        def resident():return int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')
        before=resident();started=time.process_time()
        trim.argtypes=[ctypes.c_size_t];trim.restype=ctypes.c_int;result=trim(0)
        self.metrics['enrollment_heap_release']=dict(supported=True,allocator_released=bool(result),
            rss_before_bytes=before,rss_after_bytes=resident(),cpu_seconds=time.process_time()-started)

    def _watch(self,path,kind):
        path=path if isinstance(path,Path) else Path(path);key=(kind,str(path))
        if key in self.path_watches:
            try:info=path.stat()
            except (FileNotFoundError,NotADirectoryError):return
            if self.watch_identities.get(key)==(info.st_dev,info.st_ino):return
        try:handle=os.open(path,os.O_PATH|os.O_CLOEXEC)
        except (FileNotFoundError,NotADirectoryError):return
        try:
            held=os.fstat(handle);identity=(held.st_dev,held.st_ino)
            if kind=='file' and not stat.S_ISREG(held.st_mode):return
            self._local_device(held.st_dev)
            wd=self.libc.inotify_add_watch(self.fd,os.fsencode(f'/proc/self/fd/{handle}'),_MASK|(_OPEN if kind=='file' else 0)|0x20000000)
        finally:os.close(handle)
        if wd<0:
            error=ctypes.get_errno()
            if error in (errno.ENOENT,errno.ENOTDIR):return
            raise OSError(error,os.strerror(error),str(path))
        previous=self.path_watches.get(key)
        if previous is not None and previous!=wd:self._unwatch_key(key,previous)
        entries=self.watches.get(wd)
        if entries is None:self.watches[wd]=key
        elif isinstance(entries,set):entries.add(key)
        elif entries!=key:self.watches[wd]={entries,key}
        self.path_watches[key]=wd
        self.watch_identities[key]=identity
        if kind=='file':self.process_proof_dirty=True

    def _local_device(self,device):
        """Qualify the held inode against this observed mount generation.

        Directory enrollment may contain thousands of files on one device.
        Parsing mountinfo and resolving the same directory for every inode
        adds no proof. MountGuard rejects relevant binding changes before a
        frame; the actual held inode supplies its device, including file binds.
        """
        if getattr(self,'_local_mount_generation',None)!=self.mount_guard.digest:
            types=defaultdict(set)
            for line in self.mount_guard.raw.splitlines():
                left,right=line.split(' - ',1);major,minor=left.split()[2].split(':')
                types[os.makedev(int(major),int(minor))].add(right.split()[0])
            allowed={'ext4','xfs','btrfs','tmpfs','overlay'}
            self._qualified_devices={dev for dev,kinds in types.items() if kinds<=allowed}
            self._local_mount_generation=self.mount_guard.digest
        if device not in self._qualified_devices:
            raise SourceProofUnavailable('source inode device has no qualified local event coverage')

    def _unwatch_key(self,key,wd):
        if self.path_watches.get(key)==wd:self.path_watches.pop(key,None);self.watch_identities.pop(key,None)
        entries=self.watches.get(wd)
        if isinstance(entries,set):
            entries.discard(key)
            if len(entries)==1:self.watches[wd]=next(iter(entries))
            if entries:return
        elif entries!=key:return
        self.watches.pop(wd,None);self.ignored.add(wd);self.libc.inotify_rm_watch(self.fd,wd)

    def _watch_keys(self,wd):
        entries=self.watches.get(wd)
        return entries if isinstance(entries,set) else (entries,) if entries is not None else ()

    def _unwatch(self,path,kind):
        key=(kind,str(path))
        wd=self.path_watches.get(key)
        if wd is not None:self._unwatch_key(key,wd)

    def _replace_dependencies(self,parent,dependencies):
        previous=set(self.path_dependencies.get(parent,()))
        current=set(dependencies)
        for dependency in previous-current:
            self.dependencies[dependency].discard(parent)
            self.dependency_dirs[str(Path(dependency).parent)]-=1
            if not self.dependencies[dependency]:
                self.dependencies.pop(dependency,None)
                if not self.connection.execute('SELECT 1 FROM source_files WHERE path=? LIMIT 1',(dependency,)).fetchone():
                    self._unwatch(dependency,'file')
        for dependency in current-previous:
            self.dependencies[dependency].add(parent)
            self.dependency_dirs[str(Path(dependency).parent)]+=1
        if dependencies:self.path_dependencies[parent]=tuple(dependencies)
        else:self.path_dependencies.pop(parent,None)
        self.connection.executemany('DELETE FROM source_dependencies WHERE parent=? AND path=?',
                                    ((parent,p) for p in previous-current))
        for dependency in (current-previous)|(current&self.dirty_dependencies):
            directory=Path(dependency).parent
            while not directory.is_dir() and directory!=directory.parent:directory=directory.parent
            self._watch(directory,'dir');self._watch(dependency,'file')
            try:
                info=Path(dependency).stat();identity=(info.st_dev,info.st_ino)
            except FileNotFoundError:identity=(None,None)
            self.connection.execute('INSERT INTO source_dependencies VALUES(?,?,?,?) ON CONFLICT(parent,path) DO UPDATE SET dev=excluded.dev,ino=excluded.ino',(parent,dependency,*identity))

    def _mount_scopes(self):
        roots={str(prefix) for prefix in self.prefixes}
        roots.update(str(prefix.resolve()) for prefix in self.prefixes)
        roots.update(str(prefix) for prefix in self.scopes.prefixes)
        roots.update(str(prefix.resolve()) for prefix in self.scopes.prefixes)
        for directory,n in self.dependency_dirs.items():
            if n and not any(directory==p or directory.startswith(p.rstrip('/')+'/') for p in roots):
                roots.add(directory)
        return roots

    def _walk(self,path,candidates):
        path=Path(path)
        if path.is_symlink():
            if not path.exists():raise SourceProofUnavailable('unresolved source symlink has no complete event coverage')
            self.directory_aliases.add(str(path))
            if not any(r.includes_directory(path) and r.follows_directory_symlink(path) for r in self.rules):return
        else:self.directory_aliases.discard(str(path))
        parent=path
        while not parent.is_dir():
            if parent==parent.parent:raise SourceProofUnavailable('no watchable source ancestor')
            parent=parent.parent
        self._watch(parent,'dir')
        if parent!=path:return
        _local_filesystem(path)
        # Watch before listing: creations during enrollment remain queued.
        self.metrics['directories_walked']+=1
        try:
            with os.scandir(path) as entries:
                for entry in entries:
                    child=path/entry.name
                    if (entry.is_symlink() and not child.exists()
                            and any(r.matches(child) or r.includes_directory(child) for r in self.rules)):
                        raise SourceProofUnavailable('unresolved source symlink has no complete event coverage')
                    if any(rule.matches(child) for rule in self.rules):candidates.add(str(child))
                    if entry.is_dir() and any(rule.includes_directory(child) for rule in self.rules):
                        if entry.is_symlink():
                            self.directory_aliases.add(str(child))
                            if not any(r.includes_directory(child) and r.follows_directory_symlink(child) for r in self.rules):continue
                            # Follow explicit directory aliases, but reject a
                            # cycle rather than silently dropping coverage.
                            if child.resolve() in (p.resolve() for p in child.parents):
                                raise SourceProofUnavailable('source directory symlink cycle')
                        self._walk(child,candidates)
        except FileNotFoundError:return

    def _save_head(self):
        self.head['owners']=[self.owner_proof.root,self.owner_proof.size]
        self._store_head()

    def _store_head(self):
        self.head['observed_at_ns']=time.time_ns()
        body=_encode(self.head)
        self.connection.execute('INSERT INTO source_head VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body,sha256=excluded.sha256',(body,_sha(body)))

    def invalidate(self,reason):
        if self.connection.in_transaction:self.connection.rollback()
        self.valid=False
        with self.connection:
            self.connection.execute('BEGIN IMMEDIATE')
            row=self.connection.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
            if row is None or _sha(row[0])!=row[1]:
                raise SourceProofUnavailable('source checkpoint corrupt')
            committed=private_json.loads(row[0])
            if committed['epoch']!=self.epoch:
                raise SourceProofUnavailable('source checkpoint ownership changed')
            # An in-memory proof may reference pages rolled back above. Keep
            # the last committed roots and cursor and attach the loss reason.
            self.head={**committed,'valid':False,'reason':reason}
            self._store_head()

    def _event(self,owner,path):
        self.head['sequence']+=1
        previous=self.head['journal_root'];seq=self.head['sequence']
        digest=_sha(_encode([previous,seq,owner,path]))
        self.connection.execute('INSERT INTO source_events VALUES(?,?,?,?,?)',(seq,owner,path,previous,digest))
        self.head['journal_root']=digest

    def reconfigure(self,rules):
        """Selector changes enroll/retire only the affected owners."""
        before={r.owner:r for r in self.rules};after={r.owner:r for r in rules}
        if len(after)!=len(rules):raise ValueError('duplicate source owner')
        changed={key for key in before.keys()|after.keys() if before.get(key)!=after.get(key)}
        if not changed:return
        if not self.connection.in_transaction:self.connection.execute('BEGIN IMMEDIATE')
        updates={}
        retired_paths=set()
        for owner in changed:
            for path, in self.connection.execute('SELECT path FROM source_files WHERE owner=?',(owner,)):
                retired_paths.add(path)
                self._event(owner,path)
            self.connection.execute('DELETE FROM source_files WHERE owner=?',(owner,))
            self.connection.execute('DELETE FROM source_owners WHERE owner=?',(owner,))
            ProofMap.retire(self.connection,'source.files:'+owner);self.owner_states.pop(owner,None)
            updates[owner]=None
        self.owner_proof.update(updates);self.rules=tuple(rules)
        for owner in changed&after.keys():
            rule=after[owner];self.owner_states[owner]=ProofMap(self.connection,'source.files:'+owner,storage='zlib')
            prefix=rule.prefix;_local_filesystem(prefix)
            if prefix not in self.prefixes:self.prefixes.append(prefix)
            self.root_identities[str(prefix)]=_root_identity(prefix)
            self._watch(prefix if prefix.is_dir() else prefix.parent,'dir')
            # Enumeration is local to a new/changed rule, never all owners.
            if rule.kind=='exact':candidates={rule.pattern}
            else:
                candidates=set();original=self.rules
                try:self.rules=(rule,);self._walk(prefix,candidates)
                finally:self.rules=original
            self._apply(candidates)
            proof=self.owner_states[owner]
            digest=_sha(_encode([proof.root,proof.size]))
            self.connection.execute('INSERT OR REPLACE INTO source_owners VALUES(?,?,?,?)',(owner,proof.root,proof.size,digest))
            self.owner_proof.update({owner:digest})
        self.head['rules']=_sha(_encode([dict(owner=r.owner,pattern=r.pattern,kind=r.kind) for r in self.rules]))
        self.head['owner_order']=[r.owner for r in self.rules]+self.scopes.names
        for path in retired_paths:
            self.connection.execute('DELETE FROM source_inodes WHERE path=? AND NOT EXISTS(SELECT 1 FROM source_files WHERE path=?)',(path,path))
        self._save_head();self.connection.commit()

    def _chosen(self,rule,path):
        if not rule.matches(path):return None
        if rule.kind=='declared' and not self.scopes.contains(rule.owner,path):return None
        if any(str(path).startswith(alias+os.sep) and not rule.follows_directory_symlink(Path(alias))
               for alias in self.directory_aliases):return None
        if rule.kind not in ('raw','exact','declared') or rule.kind=='exact' and rule.pattern.endswith('.parquet'):
            plain=Path(str(path).removesuffix('.source.json').removesuffix('.manifest.json'));manifest=Path(str(plain)+'.manifest.json')
            options=(Path(str(plain)+'.source.json'),manifest,plain)
        else:options=(path,)
        for candidate in options:
            try:info=candidate.stat()
            except FileNotFoundError:continue
            if rule.kind not in ('flat','raw') and not stat.S_ISREG(info.st_mode):continue
            return candidate
        return None

    def _retained_partition_witness(self, owner, path, fence):
        from stockagent.live.data_monitor_inventory import _is_partition_source, _valid_source_identity
        if not _is_partition_source(Path(path)):
            return None
        row = self.connection.execute('SELECT body,sha256 FROM source_files WHERE owner=? AND path=?',
                                      (owner,path)).fetchone()
        if row is None:
            return None
        expected = self.owner_states[owner].get_many([path])[path]
        if row[1] != expected or _value_digest(owner,path,row[0]) != expected:
            raise SourceProofUnavailable('retained partition source proof corrupt')
        identity = private_json.loads(row[0])['identity']
        if _valid_source_identity(identity) and len(identity) == 6 and identity[:5] == fence:
            return RetainedPartitionWitness(identity[5])
        return None

    def _apply(self,paths,*,enrolling=False):
        changes=defaultdict(dict);resolved={}
        progress=getattr(self,'_progress',None)
        for processed,key in enumerate(paths,1):
            if progress is not None and processed%1000==0:progress('identities',processed)
            path=Path(key)
            for rule in self._rules_for(path):
                if not rule.matches(path):continue
                plain=str(path).removesuffix('.source.json').removesuffix('.manifest.json')
                logical = rule.kind not in ('raw','exact','declared') or rule.kind=='exact' and rule.pattern.endswith('.parquet')
                aliases={plain,plain+'.manifest.json',plain+'.source.json'} if logical else {str(path)}
                chosen=self._chosen(rule,path)
                if chosen is None:
                    self.unsettled.difference_update(aliases)
                for alias in aliases:changes[rule.owner][alias]=None
                if chosen is not None:
                    name=str(chosen)
                    if name not in resolved:
                        self._watch(chosen,'file')
                        try:
                            fence=file_identity(chosen.stat())
                            before_deps=declared_dependencies(chosen)
                            self._replace_dependencies(name,before_deps)
                            witness = (self._retained_partition_witness(rule.owner,name,fence)
                                       if enrolling and self.retained_partition_proofs else None)
                            proof = {'witness':witness} if witness is not None else {}
                            identity,deps=resolve_identity(chosen,**proof)
                            deps=list(dict.fromkeys([*before_deps,*deps]))
                            if set(deps)!=set(before_deps):
                                self._replace_dependencies(name,deps)
                                identity,_=resolve_identity(chosen,**proof)
                            if (identity[:5]!=fence or self.watch_identities.get(('file',name))!=tuple(identity[:2])):
                                raise SourceProofUnavailable('pointer or watched inode changed during dependency enrollment')
                        except (FileNotFoundError,SourceProofUnavailable):
                            self.unsettled.add(name)
                            continue
                        self.unsettled.discard(name);self.metrics['identities_read']+=1
                        resolved[name]=_encode(dict(identity=identity,dependencies=deps))
                    changes[rule.owner][name]=resolved[name]
        owner_changes={}
        for owner,values in changes.items():
            proof=self.owner_states[owner];expected=proof.get_many(list(values));leaf_changes={}
            for processed,(path,body) in enumerate(values.items(),1):
                if progress is not None and processed%1000==0:progress('source_rows',processed)
                if path in self.unsettled:
                    continue
                digest=_value_digest(owner,path,body) if body is not None else None
                old=self.connection.execute('SELECT body,sha256 FROM source_files WHERE owner=? AND path=?',(owner,path)).fetchone()
                if (old[1] if old else None)!=expected[path] or old and _value_digest(owner,path,old[0])!=old[1]:
                    raise SourceProofUnavailable('source index row corrupt')
                if enrolling and old:self.metrics['source_rows_revalidated']+=1
                if enrolling and body is not None and digest==expected[path]:
                    # Rebuild/repair the derived inode lookup from the freshly
                    # measured identity even when immutable metadata is reused.
                    identity=private_json.loads(body)['identity']
                    self.connection.execute('INSERT INTO source_inodes VALUES(?,?,?) ON CONFLICT(path) '
                        'DO UPDATE SET dev=excluded.dev,ino=excluded.ino '
                        'WHERE dev IS NOT excluded.dev OR ino IS NOT excluded.ino',(path,*identity[:2]))
                if digest==expected[path]:continue
                if body is None:
                    self.connection.execute('DELETE FROM source_files WHERE owner=? AND path=?',(owner,path))
                    self.metrics['source_rows_deleted']=self.metrics.get('source_rows_deleted',0)+1
                    self.connection.execute('DELETE FROM source_inodes WHERE path=? AND NOT EXISTS(SELECT 1 FROM source_files WHERE path=?)',(path,path))
                    self.connection.execute('DELETE FROM source_dependencies WHERE parent=? AND NOT EXISTS(SELECT 1 FROM source_files WHERE path=?)',(path,path))
                    if not self.connection.execute('SELECT 1 FROM source_files WHERE path=? LIMIT 1',(path,)).fetchone():
                        self._replace_dependencies(path,[]);self.path_dependencies.pop(path,None);self._unwatch(path,'file')
                else:
                    sort_key=b'\0'.join(os.fsencode(p) for p in Path(path).parts)+b'\0'
                    self.connection.execute('INSERT INTO source_files VALUES(?,?,?,?,?) ON CONFLICT(owner,path) DO UPDATE SET sort_key=excluded.sort_key,body=excluded.body,sha256=excluded.sha256',(owner,path,sort_key,body,digest))
                    self.metrics['source_rows_written']=self.metrics.get('source_rows_written',0)+1
                    identity=private_json.loads(body)['identity']
                    self.connection.execute('INSERT INTO source_inodes VALUES(?,?,?) ON CONFLICT(path) DO UPDATE SET dev=excluded.dev,ino=excluded.ino',(path,*identity[:2]))
                leaf_changes[path]=digest
                if not enrolling:
                    self._event(owner,path)
            proof.update(leaf_changes)
            digest=_sha(_encode([proof.root,proof.size]))
            self.connection.execute('INSERT INTO source_owners VALUES(?,?,?,?) ON CONFLICT(owner) DO UPDATE SET root=excluded.root,n=excluded.n,sha256=excluded.sha256 WHERE sha256 IS NOT excluded.sha256',(owner,proof.root,proof.size,digest))
            owner_changes[owner]=digest
        if enrolling:
            for owner,proof in self.owner_states.items():
                if owner in owner_changes:continue
                digest=_sha(_encode([proof.root,proof.size]))
                self.connection.execute('INSERT INTO source_owners VALUES(?,?,?,?) ON CONFLICT(owner) DO UPDATE SET root=excluded.root,n=excluded.n,sha256=excluded.sha256 WHERE sha256 IS NOT excluded.sha256',(owner,proof.root,proof.size,digest))
                owner_changes[owner]=digest
        self.owner_proof.update(owner_changes)

    def _drain(self,*,collect_only=False):
        paths=set();new_directories=set();removed_directories=set()
        for raw in self.pump.barrier():
            offset=0
            while offset<len(raw):
                wd,mask,cookie,n=struct.unpack_from('iIII',raw,offset);offset+=16
                name=os.fsdecode(raw[offset:offset+n].split(b'\0',1)[0]);offset+=n
                self.metrics['events']+=1
                if collect_only:self.collected_events+=1
                if mask&(_OVERFLOW|_UNMOUNT):
                    reason = 'source event queue overflow' if mask & _OVERFLOW else 'source event filesystem unmounted'
                    self.invalidate(reason)
                    raise SourceProofUnavailable(self.head['reason'])
                if mask&_OPEN and mask&~(_OPEN|_ISDIR)==0:
                    # Pure opens only invalidate process qualification. They
                    # need neither alias expansion nor Path allocation, even
                    # for a full SQL reader opening every enrolled file.
                    if wd in self.watches:self.process_proof_dirty=True
                    continue
                keys=list(self._watch_keys(wd))
                if mask&_IGNORED:
                    self.watches.pop(wd,None)
                    for key in keys:
                        if self.path_watches.get(key)==wd:self.path_watches.pop(key,None);self.watch_identities.pop(key,None)
                    if wd in self.ignored:self.ignored.discard(wd);continue
                    # Deleted/replaced inodes are reconciled through the parent.
                    for kind,path in keys:
                        paths.add(path)
                        if kind=='dir':
                            prefix=path+os.sep
                            paths.update(r[0] for r in self.connection.execute('SELECT DISTINCT path FROM source_files WHERE path>=? AND path<?',(prefix,prefix+'\U0010ffff')))
                            self.scopes.directory_change(Path(path),paths)
                    continue
                for kind,base in keys:
                    path=Path(base)/name if name else Path(base)
                    if mask&_OPEN:
                        self.process_proof_dirty=True
                        if mask&~(_OPEN|_ISDIR)==0:
                            # Open is a process-qualification change, not a
                            # file-content change. Ordinary readback must not
                            # stat/rewrite every file it just read. Writes,
                            # writable close, and attribute events still add
                            # the exact inode paths below.
                            continue
                    paths.add(str(path));paths.update(self.dependencies.get(str(path),()))
                    if str(path) in self.dependencies:self.dirty_dependencies.add(str(path))
                    if mask&(_MODIFY|_CLOSE_WRITE):self.recent_writes.add(str(path))
                    if mask&_ISDIR and mask&(_CREATE|_MOVED_TO):new_directories.add(path)
                    if mask&_ISDIR and mask&(_CREATE|_MOVED_TO):
                        self.scopes.directory_change(path,paths)
                        prefix=str(path)+os.sep
                        for parent,dependency in self.connection.execute('SELECT parent,path FROM source_dependencies WHERE path>=? AND path<?',(prefix,prefix+'\U0010ffff')):
                            paths.add(parent);self.dirty_dependencies.add(dependency)
                    if mask&_ISDIR and mask&(_DELETE|_MOVED_FROM):removed_directories.add(path)
                    if (not mask&_ISDIR and mask&(_DELETE|_MOVED_FROM)
                            and self.path_watches.get(('dir',str(path)))):
                        # inotify marks a removed directory symlink as a link,
                        # without IN_ISDIR. Its indexed descendants still need
                        # retirement, even though the target inode survives.
                        removed_directories.add(path)
        for directory in removed_directories:
            self.scopes.directory_change(directory,paths)
            prefix=str(directory)+os.sep
            # The index, not a vanished filesystem tree, supplies old members.
            for (path,) in self.connection.execute('SELECT DISTINCT path FROM source_files WHERE path>=? AND path<?',(prefix,prefix+'\U0010ffff')):paths.add(path)
            for wd in list(self.watches):
                obsolete={key for key in self._watch_keys(wd) if key[1]==str(directory) or key[1].startswith(prefix)}
                for key in obsolete:self._unwatch_key(key,wd)
        for directory in sorted(new_directories,key=lambda p:len(p.parts)):
            if any(rule.includes_directory(directory) for rule in self.rules):self._walk(directory,paths)
        # A new literal-prefix directory may be several levels below the
        # nearest existing ancestor watched during initial enrollment.
        for path in list(paths):
            candidate=Path(path)
            if candidate.is_symlink() and candidate.is_dir():self.scopes.directory_change(candidate,paths)
            if (candidate.is_symlink() and not candidate.exists()
                    and any(r.matches(candidate) or r.includes_directory(candidate) for r in self.rules)):
                raise SourceProofUnavailable('unresolved source symlink has no complete event coverage')
            if candidate.is_dir() and any(rule.includes_directory(candidate) for rule in self.rules):
                if candidate.is_symlink():
                    prefix=str(candidate)+os.sep
                    paths.update(r[0] for r in self.connection.execute('SELECT DISTINCT path FROM source_files WHERE path>=? AND path<?',(prefix,prefix+'\U0010ffff')))
                    self._walk(candidate,paths)
                elif not self.path_watches.get(('dir',str(candidate))):self._walk(candidate,paths)
        if collect_only:
            selected={p for p in paths if any(r.matches(Path(p)) for r in self._rules_for(Path(p)))}
            for path in selected:self._watch(path,'file')
            self.pending_paths.update(selected)
        else:
            paths.update(self.pending_paths);self.pending_paths.clear()
            self._apply(paths);self.dirty_dependencies.clear()

    def _writable_sources(self):
        # inotify does not report mmap stores. Inspect writable mappings and
        # still-open writable descriptors, then stat only their enrolled source
        # inodes. Keep a final probe after close/unmap. No payload is read here.
        inodes=set();mapped_inodes=set();potential_inodes=set();descriptor_inodes=set();processes=0;descriptors=0
        self.unobserved_descriptors=0
        candidates=defaultdict(list)
        with os.scandir('/proc') as entries:
            for process in entries:
                if not process.name.isdecimal():continue
                try:
                    for dev,ino,writable in shared_file_mappings(process.path+'/maps',metrics=self.metrics):
                        pair=(dev,ino)
                        inodes.add(pair)
                        if writable:mapped_inodes.add(pair)
                        else:potential_inodes.add(pair)
                    processes+=1
                    with os.scandir(process.path+'/fd') as descriptor_entries:
                        for descriptor in descriptor_entries:
                            try:
                                target=os.readlink(descriptor.path)
                                if not target.startswith('/'):continue
                                metadata=_descriptor_stat(descriptor.path)
                                if stat.S_ISREG(metadata.st_mode) and metadata.st_ino < (1 << 63):
                                    pair=(metadata.st_dev,metadata.st_ino);inodes.add(pair)
                                    candidates[pair].append((descriptor.path,process.path+'/fdinfo/'+descriptor.name))
                            except (FileNotFoundError,ProcessLookupError):continue
                            except OSError as error:
                                if error.errno != errno.ENODEV:
                                    raise
                                self.unobserved_descriptors+=1
                except (FileNotFoundError,ProcessLookupError):continue
                except PermissionError as error:
                    raise SourceProofUnavailable('cannot qualify writable process mappings: '+process.name) from error
        source_paths=defaultdict(set)
        pairs=tuple(pair for pair in inodes if pair[1] < (1 << 63))
        for offset in range(0,len(pairs),200):
            batch=pairs[offset:offset+200]
            values=','.join('(?,?)' for _ in batch)
            sql=f'WITH candidates(dev,ino) AS (VALUES {values}) '
            for path,dev,ino in self.connection.execute(sql+
                'SELECT i.path,c.dev,c.ino FROM candidates c CROSS JOIN source_inodes i INDEXED BY source_inode '
                'ON i.dev=c.dev AND i.ino=c.ino UNION ALL '
                'SELECT d.parent,c.dev,c.ino FROM candidates c CROSS JOIN source_dependencies d INDEXED BY source_dependency_inode '
                'ON d.dev=c.dev AND d.ino=c.ino',tuple(value for pair in batch for value in pair)):
                source_paths[dev,ino].add(path)
        for pair,open_fds in candidates.items():
            if pair not in source_paths:
                continue
            for descriptor,info_path in open_fds:
                try:
                    with open(info_path,'rb') as info:
                        flags=next((int(line.split()[1],8) for line in info if line.startswith(b'flags:')),0)
                    descriptors+=1
                    if flags&os.O_ACCMODE in (os.O_WRONLY,os.O_RDWR):
                        after=_descriptor_stat(descriptor)
                        if (after.st_dev,after.st_ino)==pair:
                            descriptor_inodes.add(pair)
                except (FileNotFoundError,ProcessLookupError):continue
                except PermissionError as error:
                    raise SourceProofUnavailable('cannot qualify writable source descriptor') from error
                except OSError as error:
                    if error.errno != errno.ENODEV:
                        raise
                    self.unobserved_descriptors+=1
        result=set();mapped=set();potential=set();self.mapped_identities={}
        for (dev,ino),paths in source_paths.items():
            if (dev,ino) in potential_inodes:potential.update(paths)
            if (dev,ino) in descriptor_inodes or (dev,ino) in mapped_inodes:result.update(paths)
            if (dev,ino) in mapped_inodes:mapped.update(paths)
            if (dev,ino) in mapped_inodes:
                for path in paths:
                    row=self.connection.execute('SELECT dev,ino FROM source_inodes WHERE path=?',(path,)).fetchone()
                    if row:self.mapped_identities[path]=tuple(row)
        self.mapped_writers=mapped
        self.potential_mappings=potential
        self.metrics.update(processes_checked=self.metrics.get('processes_checked',0)+processes,
                            source_fd_flags_checked=self.metrics.get('source_fd_flags_checked',0)+descriptors,
                            distinct_regular_inodes_checked=self.metrics.get('distinct_regular_inodes_checked',0)+len(pairs),
                            process_qualification_passes=self.metrics.get('process_qualification_passes',0)+1,
                            process_proof_reused=False,writable_source_paths=len(result))
        return result

    def _quarantined_mappings(self):
        for path,identity in self.mapped_identities.items():
            self.connection.execute('INSERT INTO source_mmap_taints VALUES(?,?,?) ON CONFLICT(path) DO UPDATE SET dev=excluded.dev,ino=excluded.ino',(path,*identity))
        blocked=set()
        for path,dev,ino in self.connection.execute('SELECT path,dev,ino FROM source_mmap_taints').fetchall():
            current=self.connection.execute('SELECT dev,ino FROM source_inodes WHERE path=?',(path,)).fetchone()
            if current is None or tuple(current)!=(dev,ino):self.connection.execute('DELETE FROM source_mmap_taints WHERE path=?',(path,))
            else:blocked.add(path)
        return blocked

    def barrier(self,*,progress=None):
        if self.closed or not self.valid:raise SourceProofUnavailable('source observer is invalid')
        self._progress=progress
        self.metrics=dict(identities_read=0,directories_walked=0,events=self.collected_events)
        self.collected_events=0
        try:
            if not self.connection.in_transaction:self.connection.execute('BEGIN IMMEDIATE')
            try:self.mount_guard.check(self._mount_scopes)
            except ValueError as error:raise SourceProofUnavailable(str(error)) from error
            for prefix in self.prefixes:
                identity=_root_identity(prefix)
                if identity!=self.root_identities[str(prefix)]:
                    _local_filesystem(prefix)
                    paths={r[0] for r in self.connection.execute('SELECT DISTINCT path FROM source_files WHERE path>=? AND path<?',(str(prefix)+os.sep,str(prefix)+os.sep+'\U0010ffff'))}
                    self._walk(prefix,paths);self._apply(paths)
                    self.root_identities[str(prefix)]=identity
            for prefix in self.scopes.prefixes:
                identity=_root_identity(prefix)
                if identity!=self.scope_root_identities.get(str(prefix)):
                    paths=set(self.scopes.under(prefix))
                    for path in paths:self.scopes.watch_path(path)
                    self._apply(paths);self.scope_root_identities[str(prefix)]=identity
            # Register newly created source inodes before matching writable
            # mappings; a new mmap must not evade its first consumer barrier.
            self._drain()
            if self.process_proof_dirty or self.active_writers or self.potential_mappings or self.unobserved_descriptors:
                self.process_proof_dirty=False
                active=self._writable_sources()
            else:
                active=set()
                self.metrics.update(processes_checked=0,writable_regular_fds_checked=0,writable_source_paths=0,
                                    process_proof_reused=True)
            self._apply(active|self.active_writers|self.recent_writes|self.unsettled)
            self.active_writers=active;self.recent_writes=set()
            self._drain()
            if self.process_proof_dirty:
                # Resolving a changed manifest may open its own dependencies.
                # Qualify those opens after the read, without making every
                # ordinary consumer wait for another timer invocation. Further
                # racing opens remain explicitly pending at this boundary.
                self.process_proof_dirty=False
                active=self._writable_sources()
                self._apply(active|self.active_writers|self.recent_writes|self.unsettled)
                self.active_writers=active;self.recent_writes=set();self._drain()
            self.mapped_writers=self._quarantined_mappings()
            self.head.update(valid=not (self.mapped_writers or self.unsettled or self.process_proof_dirty
                                        or self.unobserved_descriptors),
                reason='source shared writable mapping requires a new canonical artifact identity' if self.mapped_writers else
                       'source descriptors temporarily unavailable; retry barrier' if self.unobserved_descriptors else
                       'source opened during process qualification; retry barrier' if self.process_proof_dirty else
                       'source changed during identity validation' if self.unsettled else None)
            self._save_head();self.connection.commit();self._release_proofs()
        except BaseException as error:
            self.connection.rollback()
            if self.valid:
                self.invalidate(type(error).__name__+': '+str(error))
            raise
        finally:self._progress=None
        return dict(self.head)

    def _release_proofs(self):
        self.owner_proof.release_cache()
        for proof in self.owner_states.values():proof.release_cache()
        self.scopes.release_caches()

    def _rules_for(self,path):
        # Literal prefix dispatch avoids trying every provider's selector for
        # each auxiliary OpenBB/FinMind file. Reconfigure temporarily replaces
        # rules while walking one owner, so key the memo by tuple identity.
        if getattr(self,'_dispatch_generation',None) is not self.rules:
            exact=defaultdict(list);prefixes=defaultdict(list)
            for position,rule in enumerate(self.rules):
                target=exact if rule.kind=='exact' else prefixes
                target[rule.pattern if rule.kind=='exact' else str(rule.prefix)].append((position,rule))
                if rule.kind=='exact' and rule.pattern.endswith('.parquet'):
                    exact[rule.pattern+'.source.json'].append((position,rule))
            self._dispatch_exact=exact;self._dispatch_prefixes=prefixes;self._dispatch_generation=self.rules
        selected=list(self._dispatch_exact.get(str(path),()))
        for ancestor in (path,*path.parents):selected.extend(self._dispatch_prefixes.get(str(ancestor),()))
        yield from (rule for position,rule in sorted(selected))
        for owner in self.scopes.owners_for(path):yield SourceRule(owner,str(path),'declared')

    def subscribe(self,owner,changes,*,base):
        prefix=self.scopes.validate_update(owner,changes,base)
        self.connection.execute('BEGIN IMMEDIATE')
        try:
            value=self.scopes.update(owner,changes,prefix)
            self.scope_root_identities.setdefault(str(prefix),_root_identity(prefix))
            self._save_head();self.connection.commit();self._release_proofs()
            return value
        except BaseException:
            self.connection.rollback();self.invalidate('source scope subscription interrupted');raise

    def subscribe_stream(self,owner,target,chunks):
        prefix=self.scopes.validate_update(owner,{},None)
        if (type(target) is not list or len(target)!=2 or type(target[0]) is not str
                or re.fullmatch('[0-9a-f]{64}',target[0]) is None or type(target[1]) is not int or target[1]<0):
            raise ValueError('invalid initial scope target')
        self.connection.execute('BEGIN IMMEDIATE')
        try:
            value=self.scopes.enroll_stream(owner,prefix,chunks,target)
            self.scope_root_identities.setdefault(str(prefix),_root_identity(prefix))
            self._save_head();self.connection.commit();self._release_proofs()
            return value
        except BaseException:
            self.connection.rollback();self.invalidate('source scope enrollment stream interrupted');raise

    def close(self):
        if self.closed:return
        try:
            if self.valid:
                self.invalidate('observer stopped; kernel queue continuity lost')
        finally:self.connection.close();self.pump.close();os.close(self.fd);self.closed=True


class _SourcePaths(list):
    def __init__(self,frame,owner,proof):
        self.frame,self.owner,self.proof=frame,owner,proof
        self.loaded=None
    def __len__(self):return self.proof.size
    def _load(self):
        if self.loaded is None:
            rows=self.frame.connection.execute('SELECT path,body,sha256 FROM source_files WHERE owner=? ORDER BY sort_key',(self.owner,)).fetchall()
            if len(rows)!=self.proof.size:raise SourceProofUnavailable('source member coverage lost')
            expected=self.proof.get_many([row[0] for row in rows])
            for path,body,digest in rows:
                if _value_digest(self.owner,path,body)!=digest or expected[path]!=digest:
                    raise SourceProofUnavailable('source member corrupt')
                self.frame.memo[path]=private_json.loads(body)['identity']
            self.loaded=[Path(row[0]) for row in rows]
        return self.loaded
    def __iter__(self):return iter(self._load())
    def __getitem__(self,key):return self._load()[key]
    def __eq__(self,other):return self._load()==other
    def __ne__(self,other):return not self==other


class SourceFrame:
    def __init__(self,database,*,epoch=None,connect_timeout=30.):
        self.connection=sqlite3.connect(Path(database).absolute().as_uri()+'?mode=ro',uri=True,timeout=connect_timeout)
        self.connection.execute('BEGIN');self._selected=None;self.memo={};self.proofs={};self._delta_cache={}
        try:
            row=self.connection.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
            if row is None or _sha(row[0])!=row[1]:raise SourceProofUnavailable('source checkpoint corrupt')
            self.head=private_json.loads(row[0])
            if (self.head['policy']!=POLICY or self.head.get('implementation') not in COMPATIBLE_IMPLEMENTATIONS
                    or not self.head['valid'] or epoch is not None and self.head['epoch']!=epoch):
                raise SourceProofUnavailable('source epoch is not valid')
            pid,started=self.head['observer']
            try:actual=Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()[19]
            except OSError as error:raise SourceProofUnavailable('source observer is not running') from error
            if actual!=started:raise SourceProofUnavailable('source observer process identity changed')
            self.owner_proof=ProofMap(self.connection,'source.owners',root=self.head['owners'][0],size=self.head['owners'][1])
        except BaseException:self.close();raise

    def __enter__(self):return self
    def __exit__(self,*args):self.close()
    def close(self):
        self.connection.close()
        # The daemon's initial selector parity frame can contain every source
        # identity. Closing SQLite alone left that complete decoded graph alive
        # in the long-lived main() local variable.
        self._selected=None;self.memo.clear();self.proofs.clear();self._delta_cache.clear()
        proof=getattr(self,'owner_proof',None)
        if proof is not None:proof.release_cache()

    @classmethod
    def live(cls,root,socket_path,*,progress=False,deadline_seconds=None):
        # The actor holds this RPC until our read transaction is established.
        # Otherwise an intervening subscription/event can invalidate the head
        # between the barrier reply and BEGIN/SELECT, discarding an expensive
        # caller transaction even though a qualified generation just existed.
        started = time.monotonic()
        deadline = None if deadline_seconds is None else started + deadline_seconds

        def remaining():
            if deadline is None:
                return 120.
            seconds = deadline - time.monotonic()
            if seconds <= 0:
                raise TimeoutError('source snapshot barrier deadline exceeded')
            return min(120., seconds)

        attempts = 0
        while True:
            frame=None
            phase = 'connect'
            try:
                with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as channel:
                    channel.settimeout(remaining());channel.connect(str(socket_path))
                    attempts += 1
                    request=dict(op='snapshot',root=str(Path(root).absolute()))
                    if progress:request['progress']=True
                    phase = 'request'
                    channel.settimeout(remaining())
                    channel.sendall(_encode(request)+b'\n');progress_messages=0
                    phase = 'observer_reply'
                    if progress:
                        with channel.makefile('rb') as stream:
                            while True:
                                channel.settimeout(remaining())
                                line=stream.readline(4*1024*1024)
                                if not line.endswith(b'\n'):raise SourceProofUnavailable('incomplete source progress response')
                                value=json.loads(line)
                                if type(value) is dict and set(value)=={'progress'}:
                                    step=value['progress']
                                    if (type(step) is not dict or set(step)!={'stage','processed'} or step['stage'] not in ('identities','source_rows')
                                            or type(step['processed']) is not int or step['processed']<=0):
                                        raise SourceProofUnavailable('invalid source progress response')
                                    progress_messages+=1;continue
                                if type(value) is not dict or 'error' in value:raise SourceProofUnavailable(str(value))
                                break
                    else:value=cls._response(channel, remaining=remaining)
                    if value.get('pending')=='source opened during process qualification; retry barrier':continue
                    if value.get('pending'):raise SourceProofUnavailable(value['pending'])
                    reply = time.monotonic()
                    phase = 'database_pin'
                    frame=cls(value['database'],epoch=value['epoch'],
                              connect_timeout=min(30.,remaining()))
                    if (frame.head.get('repository')!=str(Path(root).absolute())
                            or type(value.get('sequence')) is not int or value['sequence']<0
                            or frame.head['sequence']!=value['sequence']):
                        raise SourceProofUnavailable('source observer repository or pinned barrier sequence mismatch')
                    channel.settimeout(remaining())
                    channel.sendall(_encode(dict(pinned=value['sequence'],epoch=value['epoch']))+b'\n')
                    phase = 'pin_ack'
                    if cls._response(channel, remaining=remaining)!={'pinned':True}:raise SourceProofUnavailable('source snapshot pin was not acknowledged')
                frame.socket_path=str(socket_path)
                frame.progress_messages=progress_messages
                frame.transport_metrics = {
                    'attempts': attempts, 'observer_reply_ms': round((reply-started)*1000, 3),
                    'database_pin_and_ack_ms': round((time.monotonic()-reply)*1000, 3),
                    'actor': value.get('metrics', {}),
                }
                return frame
            except TimeoutError as error:
                if frame is not None:frame.close()
                if deadline is None:
                    raise
                raise SourceSnapshotTimeout(phase, time.monotonic()-started) from error
            except sqlite3.OperationalError as error:
                if frame is not None:frame.close()
                code = getattr(error, 'sqlite_errorcode', 0) & 0xff
                if phase == 'database_pin' and deadline is not None and code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise SourceSnapshotTimeout(phase,time.monotonic()-started) from error
                raise
            except BaseException:
                if frame is not None:frame.close()
                raise

    @staticmethod
    def _response(channel, *, remaining=None):
        data=b''
        while not data.endswith(b'\n'):
            if remaining is not None:
                channel.settimeout(remaining())
            part=channel.recv(65536)
            if not part or len(data)>1024*1024:raise SourceProofUnavailable('invalid source observer response')
            data+=part
        value=private_json.loads(data)
        if value.get('error'):raise SourceProofUnavailable(value['error'])
        return value

    @staticmethod
    def request(root,socket_path,request,*,timeout=120.):
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as channel:
            channel.settimeout(timeout)
            channel.connect(str(socket_path))
            channel.sendall(_encode({**request,'root':str(Path(root).absolute())})+b'\n')
            return SourceFrame._response(channel)

    @staticmethod
    def subscribe_stream(root,socket_path,owner,members,target):
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as channel:
            channel.settimeout(120.);channel.connect(str(socket_path))
            channel.sendall(_encode(dict(op='subscribe_stream',root=str(Path(root).absolute()),owner=owner,target=list(target)))+b'\n')
            if SourceFrame._response(channel)!={'stream':'ready'}:raise SourceProofUnavailable('source stream was not acknowledged')
            for start in range(0,len(members),1000):
                batch=members[start:start+1000];channel.sendall(_encode({'members':batch})+b'\n')
                if SourceFrame._response(channel)!={'received':start+len(batch)}:
                    raise SourceProofUnavailable('source stream progress differs')
            channel.sendall(b'{"complete":true}\n')
            return SourceFrame._response(channel)

    def owner(self,owner):
        if owner in self.proofs:return self.proofs[owner]
        row=self.connection.execute('SELECT root,n,sha256 FROM source_owners WHERE owner=?',(owner,)).fetchone()
        expected=self.owner_proof.get_many([owner])[owner]
        if row is None or _sha(_encode(list(row[:2])))!=row[2] or row[2]!=expected:
            raise SourceProofUnavailable('source owner proof corrupt')
        proof=ProofMap(self.connection,'source.files:'+owner,root=row[0],size=row[1]);self.proofs[owner]=proof
        return proof

    @property
    def selected(self):
        if self._selected is None:
            actual={r[0] for r in self.connection.execute('SELECT owner FROM source_owners')}
            owners=self.head['owner_order']
            if len(owners)!=self.owner_proof.size or len(set(owners))!=len(owners) or set(owners)!=actual:
                raise SourceProofUnavailable('source owner membership lost')
            self._selected={};auxiliary=set(self.head.get('auxiliary_owners',[]))
            for owner in owners:
                if owner in auxiliary:continue
                proof=self.owner(owner)
                self._selected[owner]=_SourcePaths(self,owner,proof)
        return self._selected

    def scope_info(self,owner):
        from stockagent.live.source_event_scopes import read_scope
        return read_scope(self,owner)

    def scope(self,owner):
        self.scope_info(owner)
        return _SourcePaths(self,owner,self.owner(owner))

    def observation(self,path):
        """Authenticate the inode identity and its declared alias dependencies."""
        name=str(path)
        row=self.connection.execute('SELECT owner,body,sha256 FROM source_files WHERE path=? LIMIT 1',(name,)).fetchone()
        if row is None:raise KeyError(name)
        owner,body,digest=row
        if _value_digest(owner,name,body)!=digest or self.owner(owner).get_many([name])[name]!=digest:
            raise SourceProofUnavailable('source identity corrupt')
        return private_json.loads(body)

    def identity(self,path):
        name=str(path)
        if name not in self.memo:self.memo[name]=self.observation(name)['identity']
        return self.memo[name]

    def delta(self,epoch,sequence,*,owner=None):
        if epoch!=self.head['epoch'] or type(sequence) is not int or not 0<=sequence<=self.head['sequence']:
            raise SourceProofUnavailable('source delta epoch/cursor mismatch')
        if sequence in self._delta_cache:
            return {group:set(paths) for group,paths in self._delta_cache[sequence].items() if owner is None or group==owner}
        result=defaultdict(set);expected=sequence+1;chain=None
        for seq,group,path,previous,digest in self.connection.execute('SELECT seq,owner,path,previous,digest FROM source_events WHERE seq>? AND seq<=? ORDER BY seq',(sequence,self.head['sequence'])):
            if seq!=expected:raise SourceProofUnavailable('source event journal gap')
            if (chain is not None and previous!=chain) or _sha(_encode([previous,seq,group,path]))!=digest:
                raise SourceProofUnavailable('source event journal digest mismatch')
            chain=digest
            expected+=1
            result[group].add(path)
        if expected!=self.head['sequence']+1:raise SourceProofUnavailable('source event journal coverage lost')
        if chain is not None and chain!=self.head['journal_root']:raise SourceProofUnavailable('source journal checkpoint differs')
        self._delta_cache[sequence]={group:frozenset(paths) for group,paths in result.items()}
        return {group:set(paths) for group,paths in result.items() if owner is None or group==owner}
