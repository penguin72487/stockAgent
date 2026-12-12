"""Authenticated cold-host and interrupted-observer metadata enrollment."""
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from contextlib import closing

from downloader.artifact_io import atomic_write_bytes
from stockagent import private_json


def boot_id():return Path('/proc/sys/kernel/random/boot_id').read_text().strip()
def receipt_path(database):return Path(database).with_suffix('.boot.json')
def physical_boot_receipt(database):
    """Resolve only the configured production live-directory alias, never a file redirect."""
    database=Path(database).absolute()
    root=Path(__file__).resolve().parents[2]
    if database==root/'artifacts/live/data_monitor/source_events.sqlite3':
        physical=root/'service_data/live/data_monitor'
        if database.parent.resolve(strict=True)!=physical or physical.resolve(strict=True)!=physical:
            raise ValueError('unexpected production source index directory')
        return physical/receipt_path(database).name
    return receipt_path(database)
def _encode(value):return private_json.compact_sorted_bytes(value)


def active_owner(database):
    c=sqlite3.connect(Path(database).absolute().as_uri()+'?mode=ro',uri=True,timeout=0.)
    try:row=c.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
    finally:c.close()
    if row is None or hashlib.sha256(row[0]).hexdigest()!=row[1]:raise ValueError('source checkpoint corrupt')
    head=private_json.loads(row[0]);pid,started=head['observer']
    try:current=Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()[19]
    except (FileNotFoundError,ProcessLookupError):return False
    return current==started


def attest(database,head):
    value=dict(boot_id=boot_id(),epoch=head['epoch'],observer=head['observer'],
               implementation=head['implementation'],policy='cold-host-metadata-enrollment-v1')
    body=_encode(value)
    atomic_write_bytes(receipt_path(database),_encode({'body':value,'sha256':hashlib.sha256(body).hexdigest()})+b'\n',durable=True)
    return value


def _archived_enrollment_matches(connection, receipt, repository, *, replacement=None):
    """Match the last attested observer to the exact archived checkpoint."""
    for raw, digest in connection.execute('SELECT body,sha256 FROM source_epochs'):
        archived = private_json.loads(raw)
        if archived.get('epoch') != receipt['epoch']:
            continue
        reason = archived.get('reason')
        prior_valid = archived.get('valid') is True or reason == 'observer stopped; kernel queue continuity lost'
        if replacement is not None:
            prior_valid = _recoverable_head(archived, replacement)
        return (hashlib.sha256(raw).hexdigest() == digest and prior_valid
                and archived.get('policy') == 'local-source-events-v1'
                and archived.get('repository') == repository
                and all(archived.get(key) == receipt[key] for key in ('observer', 'implementation')))
    return False


def host_boot_requires_enrollment(database,*,current_boot_id=None):
    path=receipt_path(database);info=path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022:
        raise ValueError('untrusted source boot receipt')
    value=private_json.loads(path.read_bytes());body=value['body']
    if (value['sha256']!=hashlib.sha256(_encode(body)).hexdigest()
            or body.get('policy')!='cold-host-metadata-enrollment-v1'):
        raise ValueError('source boot receipt corrupt')
    changed_boot=body['boot_id']!=(current_boot_id or boot_id())
    with closing(sqlite3.connect(Path(database).absolute().as_uri()+'?mode=ro',uri=True,timeout=0.)) as connection:
        row=connection.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
        if row is None or hashlib.sha256(row[0]).hexdigest()!=row[1]:raise ValueError('source checkpoint corrupt')
        head=private_json.loads(row[0])
        if head['epoch']==body['epoch']:
            return changed_boot
        reason=head.get('reason')
        if (changed_boot and head.get('policy')=='local-source-events-v1'
                and head.get('valid') is False and not active_owner(database)):
            if reason=='enrolling' and head.get('sequence')==0:
                return True
            # The census can finish and process live changes before the first
            # qualified barrier and boot attestation. A queue loss in that
            # interval can advance sequence, so require the exact attested
            # archive as the retry anchor instead of relying on sequence 0.
            repository=head.get('repository')
            if (_requires_new_enrollment(reason) and isinstance(repository,str)
                    and _archived_enrollment_matches(connection,body,repository)):
                return True
        raise ValueError('source boot receipt belongs to another epoch')


PLANNED_TRANSITION=Path('/run/stockagent/monitor-source-transition.json')
RECOVERABLE_QUEUE_LOSS = frozenset({
    'observer stopped; kernel queue continuity lost',
    'source event queue overflow',
    'source event filesystem unmounted',
})
_MOUNT_TOPOLOGY_LOSS = (
    'SourceProofUnavailable: source mount topology changed; explicit affected-root reconciliation required'
)
LEGACY_DESCRIPTOR_FAILURE = re.compile(
    r"OSError: \[Errno 19\] No such device: '/proc/[0-9]+/fd/[0-9]+'")


def _requires_new_enrollment(reason):
    # A changed mount permits a fresh census from the attested owner. It is
    # deliberately outside RECOVERABLE_QUEUE_LOSS, which can reuse partitions.
    return isinstance(reason, str) and (reason in RECOVERABLE_QUEUE_LOSS or reason == _MOUNT_TOPOLOGY_LOSS)


def _recoverable_head(head, implementation):
    if head.get('valid') is True:
        return True
    reason = head.get('reason')
    return isinstance(reason, str) and (_requires_new_enrollment(reason) or
        implementation != head.get('implementation') and LEGACY_DESCRIPTOR_FAILURE.fullmatch(reason) is not None)


def same_boot_recovery_allowed(database, repository, implementation):
    """Admit one new census for the exact last attested, stopped observer."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes

    path = physical_boot_receipt(database)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
        raise ValueError('untrusted source boot receipt')
    document = private_json.loads(read_stable_bytes(path, maximum=16384))
    receipt = document['body']
    if (document['sha256'] != hashlib.sha256(_encode(receipt)).hexdigest()
            or receipt.get('policy') != 'cold-host-metadata-enrollment-v1'):
        raise ValueError('corrupt previous observer attestation')
    if receipt.get('boot_id') != boot_id():
        return False
    with closing(sqlite3.connect(Path(database).absolute().as_uri()+'?mode=ro', uri=True, timeout=0.)) as connection:
        raw, digest = connection.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise ValueError('corrupt previous observer head')
        head = private_json.loads(raw)
        if (head.get('policy') != 'local-source-events-v1' or head.get('repository') != str(repository)
                or active_owner(database)):
            return False
        if head.get('epoch') == receipt.get('epoch'):
            return (all(head.get(key) == receipt.get(key) for key in ('observer', 'implementation'))
                    and _recoverable_head(head, implementation))
        # A census interrupted before its first attestation cannot certify any
        # data. It can retry from the same archived, exact authorization.
        reason = head.get('reason')
        incomplete = (head.get('implementation') == implementation and
                      (head.get('valid') is True or _requires_new_enrollment(reason)
                       or reason == 'enrolling' and head.get('sequence') == 0))
        return incomplete and _archived_enrollment_matches(connection, receipt, str(repository), replacement=implementation)


def planned_same_boot_enrollment(database, implementation, *, ticket=PLANNED_TRANSITION, now=None):
    """One exact, graceful same-boot replacement. Never silently repair a lost queue."""
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    try:info=ticket.lstat()
    except FileNotFoundError:return False
    if (not stat.S_ISREG(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022
            or ticket.resolve(strict=True)!=ticket):
        raise ValueError('untrusted observer transition ticket')
    request=private_json.loads(read_stable_bytes(ticket,maximum=16384))
    now=time.time() if now is None else now
    if (request.get('contract')!='source_observer_graceful_transition_v1'
            or request.get('database')!=str(Path(database).absolute()) or request.get('boot')!=boot_id()
            or request.get('target')!=implementation or not 0<=now-request['issued_at']<=120):
        return False
    attested=private_json.loads(read_stable_bytes(physical_boot_receipt(database),maximum=16384))
    receipt=attested['body']
    if attested['sha256']!=hashlib.sha256(_encode(receipt)).hexdigest():raise ValueError('corrupt previous observer attestation')
    with closing(sqlite3.connect(Path(database).absolute().as_uri()+'?mode=ro',uri=True,timeout=0.)) as c:
        raw,digest=c.execute('SELECT body,sha256 FROM source_head WHERE id=1').fetchone()
    if hashlib.sha256(raw).hexdigest()!=digest:raise ValueError('corrupt previous observer head')
    head=private_json.loads(raw)
    return (receipt.get('boot_id')==request['boot'] and request['target']!=receipt.get('implementation')
        and all(request.get(k)==receipt.get(k)==head.get(k) for k in ('epoch','implementation','observer'))
        and head.get('valid') is False and head.get('reason')=='observer stopped; kernel queue continuity lost'
        and not active_owner(database))
