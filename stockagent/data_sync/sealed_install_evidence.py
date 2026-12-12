"""Read-only binding of an interrupted catalog install for the worker and the public observer."""
import errno
import json
import re

from stockagent.data_sync.desync_snapshots import SnapshotError


_TRANSIENT_INSTALL_ERRORS = {'OSError', 'BlockingIOError', 'InterruptedError'}
_TRANSIENT_INSTALL_ERRNOS = {errno.ENOMEM, errno.EAGAIN, errno.EINTR, errno.ENOSPC}


def bind_interrupted_catalog_seal(directory, dataset, row):
    """Recover a sealed install from its own attempt, including older untyped ENOMEM journals."""
    if (not isinstance(row, dict) or row.get('error_type') not in _TRANSIENT_INSTALL_ERRORS or row.get('state') != 'waiting_retry'
            or row.get('domain') not in {'shared', 'host_private'} or 'snapshot_id' in row
            or not isinstance(dataset, str) or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,127}', dataset)
            or not re.fullmatch('[a-f0-9]{32}', str(row.get('attempt_id', '')))):
        return row
    code = row.get('error_errno')
    if code is None and row.get('error') == '[Errno 12] Cannot allocate memory':
        code = errno.ENOMEM
    if type(code) is not int or code not in _TRANSIENT_INSTALL_ERRNOS:
        return row
    from stockagent.data_sync.packed_member_stream import read_stable_bytes
    try:
        event = json.loads(read_stable_bytes(directory/'publication'/(dataset+'.json'), maximum=128*1024))
    except (OSError, ValueError, SnapshotError):
        return row
    if not isinstance(event,dict):
        return row
    digest, size = event.get('batch_D_generation'), event.get('batch_D_encoded_bytes')
    copied = event.get('completed_bytes')
    installed = row.get('installed_D_seal')
    if (event.get('stage') != 'installing_sealed_source_batch' or event.get('acceptance') is not False
            or event.get('dataset') != dataset or event.get('attempt_id') != row['attempt_id']
            or not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest)
            or type(size) is not int or size <= 0 or event.get('total_bytes') != size
            or type(copied) is not int or not 0 <= copied <= size
            or row.get('pending_D_object_sha256', digest) != digest or row.get('pending_D_object_bytes', size) != size
            or isinstance(installed, dict) and installed.get('encoded_sha256') == digest):
        return row
    fields = {'pending_D_object_sha256':digest, 'pending_D_object_bytes':size,
              'sealed_io_attempt':row['attempt_id'], 'error_errno':code}
    return row if all(row.get(k) == v for k,v in fields.items()) else {**row, **fields}


def catalog_seal_waiting(row):
    if (not isinstance(row, dict) or row.get('state') != 'waiting_retry'
            or row.get('domain') not in {'host_private', 'shared'} or 'snapshot_id' in row):
        return False
    error = row.get('error_type')
    size = row.get('pending_D_object_bytes')
    digest = row.get('pending_D_object_sha256')
    bound = (type(size) is int and size > 0
             and isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest) is not None)
    if row['domain'] == 'shared' and not bound:
        return False
    if error in _TRANSIENT_INSTALL_ERRORS:
        return (bound and bool(row.get('attempt_id')) and row.get('sealed_io_attempt') == row['attempt_id']
                and type(row.get('error_errno')) is int and row['error_errno'] in _TRANSIENT_INSTALL_ERRNOS)
    if error in {'WorkspaceHeadroom', 'MetadataWorkspaceCapacity', 'CapacityDeferred'}:
        # A workspace admission failure can leave a closed E pack untouched.
        if size is None and digest is None:
            return isinstance(row.get('E_capacity_wait'), dict)
        return bound or (type(size) is int and size > 0 and error == 'CapacityDeferred' and digest is None)
    return error in {'PackedPublicationBusy', '_PublicationObjectCapacity'}
