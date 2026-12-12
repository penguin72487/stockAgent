"""Read terminal return journals once per unchanged generation. Payload gates use the originals."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import stat

from stockagent.data_sync import packed_object_placement as placement
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_bytes

KEYS = ("contract", "plan_sha256", "state", "observed_at_epoch", "bytes", "reclaimed_E_allocated_bytes",
        "independent_D_readback", "copy_seconds", "verify_seconds", "retire_seconds", "copy_transport")


def _generation(path):
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_uid != os.geteuid() or st.st_mode & 0o022 or st.st_size > 65536:
        raise SnapshotError("return journal type, ownership or size differs")
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def _encode(rows):
    return json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()


def scan(root: Path, *, persist=False):
    """Return every original transaction, including plan-only and interrupted directories."""
    if not root.exists():
        return {}
    if root.resolve(strict=True) != root:
        raise SnapshotError("redirected return journal root")
    database = root.parent / "return-journal-index.json"
    st = root.stat()
    binding = [st.st_dev, st.st_ino]
    try:
        value = placement.regular_document(database, limit=64*1024**2)
        prior = value["rows"]
        if (value.get("schema_version") != 1 or value.get("root") != binding or not isinstance(prior, dict)
                or value.get("sha256") != hashlib.sha256(_encode(prior)).hexdigest()):
            prior = {}
    except (FileNotFoundError, KeyError, ValueError, TypeError):
        prior = {}
    except (OSError, SnapshotError):
        prior = {}
        persist = False
    with os.scandir(root) as entries:
        names = []
        for entry in entries:
            if entry.is_symlink():
                raise SnapshotError("redirected archive return transaction")
            if entry.is_dir(follow_symlinks=False):
                names.append(entry.name)

    def read(name):
        directory = root / name
        journal = directory / "journal.json"
        try:
            signature = _generation(journal)
        except FileNotFoundError:
            return directory, {}, None
        hit = prior.get(name)
        if (isinstance(hit, list) and len(hit) == 2 and hit[0] == signature
                and isinstance(hit[1], dict) and hit[1].get("state") == "completed"
                and hit[1].get("plan_sha256") == name and hit[1].get("independent_D_readback") is True):
            return directory, hit[1], hit
        value = placement.regular_document(journal)
        if (value.get("state") == "completed" and value.get("plan_sha256") == name
                and value.get("independent_D_readback") is True and signature == _generation(journal)):
            summary = {k:value[k] for k in KEYS if k in value}
            return directory, summary, [signature, summary]
        return directory, value, None

    journals, closed = {}, {}
    with ThreadPoolExecutor(max_workers=8, thread_name_prefix="return-journals") as readers:
        for directory, value, entry in readers.map(read, names):
            journals[directory] = value
            if entry is not None:
                closed[directory.name] = entry
    if persist and closed != prior:
        payload = dict(schema_version=1, root=binding, rows=closed, sha256=hashlib.sha256(_encode(closed)).hexdigest())
        try:
            atomic_write_bytes(database, _encode(payload), mode=0o600, durable=False)
        except OSError:
            pass  # The next wave can rebuild this cache from the durable journals.
    return journals
