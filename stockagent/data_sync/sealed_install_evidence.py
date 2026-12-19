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


def _archive_paused(dataset):
    """The downloader pause is also a publication pause on this archived root.

    No admission on unreadable or incomplete controls. An explicit unpause or
    removal is a policy change. Neither operation retires any in-flight bytes.
    """
    import os
    import stat
    from pathlib import Path
    path = Path(_ARCHIVE_PAUSE)
    try:
        meta = path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    try:
        def valid(obj):
            if len(dict(obj)) != len(obj):
                raise ValueError("duplicate pause control")
            return dict(obj)

        if (meta.st_uid != os.geteuid() or not stat.S_ISREG(meta.st_mode)
                or meta.st_nlink != 1 or meta.st_mode & 0o022 or not 0 < meta.st_size <= 16384
                or path.resolve(strict=True) != path):
            return True
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
            body = f.read(16385)
            for view in (os.fstat(f.fileno()), path.lstat()):
                if not os.path.samestat(meta, view) or view.st_ctime_ns != meta.st_ctime_ns:
                    return True
        doc = json.loads(body, object_pairs_hook=valid)
        if (len(body) != meta.st_size or not isinstance(doc, dict)
                or doc.get("contract") != "penguin.crypto-archive.pause.v1"
                or type(doc.get("paused")) is not bool
                or not isinstance(doc.get("datasets"), list)
                or not all(isinstance(ds, str) for ds in doc["datasets"])):
            return True
        return doc["paused"] and dataset in doc["datasets"]
    except (OSError, ValueError, RecursionError, RuntimeError):
        return True


_ARCHIVE_PAUSE = "/etc/stockagent/crypto-archive.paused.json"


_RETENTION = {
    "binance": ("data_binance", "shared", "/root/stockAgent/data_binance"),
    "binance-public-archive": ("data_binance_archive", "shared", "/root/stockAgent/data_binance_archive"),
    "okx": ("data_okx", "shared", "/root/stockAgent/data_okx"),
    "local-bybit": ("data_bybit", "host_private", "/root/stockAgent/service_data/stockagent-live/data_bybit"),
}


def archived_root_held(dataset, name, entry):
    scope = _RETENTION.get(dataset)
    if not scope or name != scope[0] or entry.get("publish") is not (scope[1] == "shared"):
        return False
    if entry.get("source") != (scope[0] if scope[1] == "shared" else scope[2]):
        return False
    return _archive_paused(dataset)


def archived_refresh_held(dataset, row):
    """Pause new whole-root work only after a committed predecessor is bound."""
    scope = _RETENTION.get(dataset)
    if (not scope or not isinstance(row, dict) or row.get("source") != scope[2]
            or row.get("domain") != scope[1] or "snapshot_id" in row
            or row.get("state") not in {"waiting_retry", "pending", "waiting_source_owner"}):
        return False
    refresh = row.get("freshness_refresh")
    return (isinstance(refresh, dict)
            and refresh.get("contract") == "stockagent.whole_root_refresh.v1"
            and refresh.get("source_root") == scope[0]
            and refresh.get("baseline_commit_checked") is True
            and isinstance(refresh.get("previous_snapshot_id"), str)
            and refresh["previous_snapshot_id"].startswith(dataset + "-")
            and re.fullmatch("[a-f0-9]{64}", str(refresh.get("previous_manifest_sha256", ""))) is not None
            and _archive_paused(dataset))


def catalog_seal_waiting(row):
    if isinstance(row, dict) and any(archived_refresh_held(dataset, row) for dataset in _RETENTION):
        return False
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
