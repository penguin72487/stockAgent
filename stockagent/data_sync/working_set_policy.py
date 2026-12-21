"""Exact local working-set scopes; importing this module never scans payloads."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = 'stockagent.archived_working_sets.v1'
CONTROL = ROOT/'service_data/operations/archived-working-sets'
FUTURES_ROOT = ROOT/'artifacts/markets/tw_futures_v8_margin_preparation'
SCOPES = {
    'offline-workset-self-test': CONTROL/'self-test',
    'offline-workset-self-test-copy': CONTROL/'self-test-copy',
    'offline-workset-minute-parity': ROOT/'service_data/cache/tw_minute_paper_parity_09bedd96a2f68c39',
    'offline-workset-finlab-sdk': Path('/root/finlab_db'),
    'offline-workset-shioaji-sdk': Path('/root/.shioaji/data'),
    'offline-workset-futures-research': ROOT/'artifacts/markets/tw_futures_v8_margin_preparation',
    'offline-workset-overnight-research': ROOT/'artifacts/maintenance/tw_overnight_history',
    'offline-workset-strategy-research': ROOT/'service_data/operations/tw_day_trade_strategy_switch',
}
MARKER = '.stockagent-working-set.json'
CONFIG = CONTROL/'enrollments.json'
C_REFERENCE_ROOT = Path('/root')
C_ROOT_VIEW = Path('/srv/stockagent-c-retirement-root')
DIRECT_E_COPY = frozenset({'offline-workset-finlab-sdk','offline-workset-shioaji-sdk',
                          'offline-workset-self-test-copy'})
FINLAB_LOCAL_CONTROLS = ('expiry.pkl','expiry.pkl.lock','last_reset_data_time.txt',
                         'last_reset_data_time.txt.lock','_reset_data_time.txt')


def on_demand_mounts():
    from stockagent.data_sync.transport_namespace_handoff import mounts

    return {Path(row['target']) for row in mounts(Path('/proc/self/mountinfo').read_text())
            if row['filesystem'] == 'autofs'}


def walk_metadata(root, on_demand, *, skipped, prune=()):
    """Walk local names without sending lookups to the kernel automounter."""
    root = root.absolute()
    mount = next((path for path in (root, *root.parents) if path in on_demand), None)
    if mount is not None:
        skipped.add(mount)
        return
    # scandir yields an absolute str when given our absolute root. Compare
    # those strings before querying the entry type (even a stat can mount
    # an archived workspace). Preserve the caller's Path objects for skipped.
    # Never parse/intern the millions of unrelated leaf names as Paths.
    mount_paths = {str(path): path for path in on_demand}
    pending = [root]
    while pending:
        directory = pending.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    path = entry.path
                    if path in mount_paths:
                        skipped.add(mount_paths[path])
                    elif entry.is_dir(follow_symlinks=False):
                        if entry.name not in prune:
                            pending.append(directory / entry.name)
                    else:
                        yield entry
        except (FileNotFoundError, NotADirectoryError, PermissionError):
            continue


def automount_device(source, mountinfo):
    """Identify only systemd's exact direct automount, including covered mounts."""
    matches=set()
    for line in mountinfo.splitlines():
        fields=line.split()
        if len(fields)<10 or '-' not in fields:
            continue
        boundary=fields.index('-')
        target=fields[4].replace('\\040',' ').replace('\\011','\t').replace('\\134','\\')
        if (target==str(source) and fields[3]=='/'
                and fields[boundary+1:boundary+3]==['autofs','systemd-1']):
            major,minor=map(int,fields[2].split(':'))
            matches.add(os.makedev(major,minor))
    return next(iter(matches)) if len(matches)==1 else None


def automount_flags(source,mountinfo,expected_device):
    """Preserve exact kernel flags without activating a private automount."""
    if automount_device(source,mountinfo)!=expected_device:
        raise ValueError('working-set namespace automount identity changed')
    matches=[]
    for line in mountinfo.splitlines():
        fields=line.split()
        if len(fields)<10 or '-' not in fields:continue
        boundary=fields.index('-')
        name=fields[4].replace('\\040',' ').replace('\\011','\t').replace('\\134','\\')
        if name!=str(source) or fields[3]!='/' or fields[boundary+1:boundary+3]!=['autofs','systemd-1']:
            continue
        major,minor=map(int,fields[2].split(':'))
        if os.makedev(major,minor)!=expected_device:continue
        options=set(fields[5].split(','))
        if len(options.intersection({'ro','rw'}))!=1:
            raise ValueError('working-set namespace automount flags are ambiguous')
        flags=sum(getattr(os,flag,0) for option,flag in (
            ('ro','ST_RDONLY'),('nosuid','ST_NOSUID'),('nodev','ST_NODEV'),('noexec','ST_NOEXEC'),
            ('noatime','ST_NOATIME'),('nodiratime','ST_NODIRATIME'),('relatime','ST_RELATIME')) if option in options)
        matches.append(flags)
    if len(matches)!=1:
        raise ValueError('working-set namespace automount flags are not unique')
    return matches[0]


def source_view(dataset):
    return C_ROOT_VIEW/scope(dataset).relative_to(C_REFERENCE_ROOT)


def futures_dataset(name):
    if not name or Path(name).name != name or name in {'.','..'}:
        raise ValueError('futures research scope must be one child dataset')
    return 'offline-workset-futures-'+hashlib.sha256(name.encode()).hexdigest()[:16]


def allowed_source(dataset, source):
    source = Path(source)
    if dataset in SCOPES:
        return source == SCOPES[dataset]
    return source.parent == FUTURES_ROOT and dataset == futures_dataset(source.name)


def scope(dataset):
    if dataset in SCOPES:
        return SCOPES[dataset]
    row = enrollments().get(dataset)
    if row is None:
        raise ValueError('working set is outside the reviewed local scopes')
    return Path(row['source'])


def enrollments(path=None):
    path = CONFIG if path is None else Path(path)
    if not path.exists():
        return {}
    info=path.stat()
    if (path.is_symlink() or info.st_size>256*1024 or info.st_uid!=os.geteuid() or info.st_mode & 0o022):
        raise ValueError('working-set enrollment is redirected or oversized')
    value = json.loads(path.read_bytes())
    if value.get('contract') != CONTRACT or not isinstance(value.get('datasets'), dict):
        raise ValueError('working-set enrollment contract differs')
    rows = value['datasets']
    if len(rows)>256:
        raise ValueError('working-set enrollment exceeds its dataset bound')
    for dataset, row in rows.items():
        if (set(row) != {'source', 'root_inode', 'marker_sha256'}
                or not allowed_source(dataset,row['source']) or type(row['root_inode']) is not int
                or row['root_inode'] <= 0 or not isinstance(row['marker_sha256'], str)
                or len(row['marker_sha256']) != 64
                or any(c not in '0123456789abcdef' for c in row['marker_sha256'])):
            raise ValueError('working-set fixed source identity differs')
    return rows


def marker_body(dataset, inode):
    return {'contract': CONTRACT, 'dataset': dataset, 'original_source': str(scope(dataset)),
            'original_inode': inode, 'purpose': 'byte_preserving_local_storage_handoff',
            'training_readiness': False}


def marker_bytes(dataset, inode):
    return (json.dumps(marker_body(dataset, inode), sort_keys=True, separators=(',', ':'))+'\n').encode()
