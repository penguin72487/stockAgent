"""Transfer the explicitly enrolled D:\\googlesync working copy to its private My Drive folder."""

from __future__ import annotations

import base64
import configparser
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import tempfile
import time
import uuid
import xml.etree.ElementTree as ET
from contextlib import closing, contextmanager, ExitStack
from pathlib import PurePosixPath

import requests

from stockagent.data_sync import drive_migration_spool as spool
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_bytes
from stockagent.data_sync.packed_object_placement import regular_document
from stockagent.data_sync.packed_snapshots import _try_publication_lock


CONTRACT = "stockagent.personal_googlesync_offload.v1"
STATE = Path("/var/lib/stockagent/personal-drive-offload-v1")
SOURCE = Path("/mnt/d/googlesync")
NAME = "googlesync"
FOLDER = "application/vnd.google-apps.folder"
FIELDS = "id,name,mimeType,parents,driveId,trashed,ownedByMe,shared,webViewLink,appProperties,size,sha256Checksum,version"
REPO = Path(__file__).resolve().parents[2]
TICKS_AT_UNIX_EPOCH = 621355968000000000


def save(path, value):
    atomic_write_bytes(
        path,
        json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode(),
        mode=0o600,
    )


def state_root():
    STATE.mkdir(mode=0o700, parents=True, exist_ok=True)
    st = STATE.lstat()
    if (
        STATE.resolve() != STATE
        or st.st_uid != os.geteuid()
        or stat.S_IMODE(st.st_mode) != 0o700
    ):
        raise SnapshotError("personal Drive journal must be private and local")
    return STATE


class Drive:
    def __init__(self):
        from scripts.run_drive_migration_spool import transport

        self.transport = transport()
        if self.transport is None:
            raise SnapshotError("enrolled Google account is unavailable")
        self.session = requests.Session()
        self.config = Path(
            self.transport.command[self.transport.command.index("--config") + 1]
        )
        self.quota_headers = []
        for i, part in enumerate(self.transport.command):
            if part == "--header":
                key, value = self.transport.command[i + 1].split(":", 1)
                if (
                    key.lower() == "x-goog-user-project"
                    and spool.QUOTA_PROJECT_ID.fullmatch(value.strip())
                ):
                    self.quota_headers = ["--header", key + ": " + value.strip()]
                    self.session.headers[key] = value.strip()
        self.refresh()
        account = self.request("GET", "about", fields="user(permissionId),storageQuota")
        user = account.get("user", {}).get("permissionId")
        if not isinstance(user, str) or not user:
            raise SnapshotError("could not bind the current My Drive owner")
        self.user = user

    def refresh(self):
        # rclone owns OAuth renewal. The key is never included in a receipt,
        # a command argument, a URL or a diagnostic.
        self.transport._run("about", self.transport.remote, "--json")
        cfg = configparser.ConfigParser(interpolation=None)
        with self.config.open() as f:
            cfg.read_file(f)
        token = json.loads(cfg[self.transport.remote[:-1]]["token"])["access_token"]
        self.session.headers["Authorization"] = "Bearer " + token

    def request(self, method, path, *, body=None, missing_ok=False, **params):
        if not re.fullmatch(
            r"(about|files(?:/[A-Za-z0-9_-]+)?(?:/permissions)?)", path
        ):
            raise ValueError("invalid Drive resource")
        for attempt in range(2):
            response = self.session.request(
                method,
                "https://www.googleapis.com/drive/v3/" + path,
                params=params,
                json=body,
                timeout=(10, 35),
                allow_redirects=False,
            )
            if response.status_code == 401 and not attempt:
                self.refresh()
                continue
            if response.status_code == 404 and missing_ok:
                return None
            if not response.ok:
                from stockagent.data_sync.personal_drive_resumable import check_quota
                check_quota(response)
                try:
                    reasons = [
                        e.get("reason", "rejected")
                        for e in response.json()["error"].get("errors", [])
                    ]
                except (ValueError, KeyError):
                    reasons = []
                raise SnapshotError(
                    "Drive HTTP "
                    + str(response.status_code)
                    + " "
                    + ",".join(filter(None, reasons))
                )
            return response.json()

    def private_folder(self, folder):
        if (
            folder.get("name") != NAME
            or folder.get("mimeType") != FOLDER
            or folder.get("trashed") is not False
            or folder.get("ownedByMe") is not True
            or folder.get("shared") is not False
            or folder.get("driveId")
            or len(folder.get("parents", ())) != 1
        ):
            raise SnapshotError(
                "personal My Drive folder owner, parent or privacy differs"
            )
        permissions = self.request(
            "GET",
            "files/" + folder["id"] + "/permissions",
            fields="nextPageToken,permissions(id,type,role,deleted)",
            pageSize=100,
        )
        perms = permissions.get("permissions", [])
        if (
            permissions.get("nextPageToken")
            or len(perms) != 1
            or perms[0].get("id") != self.user
            or perms[0].get("deleted")
            or perms[0].get("type") != "user"
            or perms[0].get("role") != "owner"
        ):
            raise SnapshotError("personal folder does not have an owner-only ACL")

    def bind(self, *, create=False):
        root = state_root()
        path = root / "folder.json"
        owner = hashlib.sha256(self.user.encode()).hexdigest()
        if path.exists():
            binding = regular_document(path)
            if (
                binding.get("contract") != CONTRACT
                or binding.get("owner_sha256") != owner
            ):
                raise SnapshotError("personal Drive account changed")
            folder = self.request("GET", "files/" + binding["id"], fields=FIELDS)
            self.private_folder(folder)
            if (
                folder["parents"] != [binding["parent_id"]]
                or folder.get("webViewLink") != binding["webViewLink"]
            ):
                raise SnapshotError("personal Drive folder moved or changed")
            return binding
        if not create:
            raise SnapshotError("personal folder is not enrolled")
        query = (
            "'root' in parents and trashed=false and name='googlesync' and mimeType='"
            + FOLDER
            + "'"
        )
        listed = self.request(
            "GET",
            "files",
            q=query,
            spaces="drive",
            pageSize=100,
            fields="nextPageToken,files(" + FIELDS + ")",
        )
        matches = listed.get("files", [])
        if listed.get("nextPageToken") or len(matches) > 1:
            raise SnapshotError("multiple folders share the requested My Drive path")
        intent = root / "folder-intent.json"
        if not intent.exists():
            if matches:
                file_id = matches[0]["id"]
            else:
                ids = self.request(
                    "GET", "files/generateIds", count=1, space="drive", type="files"
                )["ids"]
                if len(ids) != 1:
                    raise SnapshotError("could not allocate a unique Drive folder ID")
                file_id = ids[0]
            save(intent, {"owner_sha256": owner, "id": file_id})
        fixed = regular_document(intent)
        if fixed.get("owner_sha256") != owner or not re.fullmatch(
            "[A-Za-z0-9_-]{10,200}", fixed["id"]
        ):
            raise SnapshotError("personal folder creation intent changed")
        if matches and matches[0]["id"] != fixed["id"]:
            raise SnapshotError("personal folder name belongs to another ID")
        folder = self.request(
            "GET", "files/" + fixed["id"], fields=FIELDS, missing_ok=True
        )
        if folder is None:
            # With no parents specified Google creates the folder in My Drive.
            self.request(
                "POST",
                "files",
                fields="id",
                body={
                    "id": fixed["id"],
                    "name": NAME,
                    "mimeType": FOLDER,
                    "appProperties": {"stockagentMigration": "personal-googlesync-v1"},
                },
            )
            folder = self.request("GET", "files/" + fixed["id"], fields=FIELDS)
        self.private_folder(folder)
        listed = self.request(
            "GET",
            "files",
            q=query,
            spaces="drive",
            pageSize=100,
            fields="nextPageToken,files(id)",
        )
        if listed.get("nextPageToken") or [
            f["id"] for f in listed.get("files", [])
        ] != [fixed["id"]]:
            raise SnapshotError("created folder is not uniquely visible in My Drive")
        binding = {
            "contract": CONTRACT,
            "id": fixed["id"],
            "parent_id": folder["parents"][0],
            "owner_sha256": owner,
            "webViewLink": folder["webViewLink"],
            "name": NAME,
        }
        save(path, binding)
        return binding


def safe_relative(name):
    if (
        not isinstance(name, str)
        or not name
        or re.search(r'[\x00-\x1f\\:<>|"?*]', name)
    ):
        return False
    path = PurePosixPath(name)
    return (
        not path.is_absolute()
        and path.as_posix() == name
        and bool(path.parts)
        and all(
            part not in (".", "..") and not part.endswith((" ", "."))
            for part in path.parts
        )
    )


def native_source(folder_id, action):
    from stockagent.data_sync.workspace_volume import _readonly_native

    if action not in ("inventory", "check") or not re.fullmatch(
        r"[\w-]{10,200}", folder_id
    ):
        raise ValueError("invalid source observation")
    program = (REPO / "scripts/personal_drive_source_windows.py").read_bytes()
    script = """$ErrorActionPreference='Stop'
    [Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
    $r=[Console]::In.ReadToEnd() | ConvertFrom-Json
    $out=& py.exe -3 -c 'import base64,sys;prog=sys.argv.pop(1);exec(base64.b64decode(prog))' $r.program $r.action $r.id
    if ($LASTEXITCODE -ne 0) { throw 'Windows source or streaming-account observation failed' }
    [Console]::WriteLine($out)"""
    return _readonly_native(
        script,
        request={
            "program": base64.b64encode(program).decode(),
            "action": action,
            "id": folder_id,
        },
        timeout=480 if action == "inventory" else 90,
    )


def database(root):
    path = root / "inventory.sqlite"
    if not path.exists():
        path.touch(mode=0o600, exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS dirs (path TEXT PRIMARY KEY, cloud_id TEXT);
        CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, parent TEXT NOT NULL, size INTEGER NOT NULL,
            ticks INTEGER, file_id TEXT, state TEXT NOT NULL, reason TEXT, retry_at REAL DEFAULT 0,
            cloud_id TEXT, sha TEXT, version TEXT, allocated INTEGER, retired_at REAL);
        CREATE INDEX IF NOT EXISTS work ON files(state, parent, size DESC);
        CREATE INDEX IF NOT EXISTS priority ON files(state, size DESC);
        CREATE TABLE IF NOT EXISTS companions (path TEXT NOT NULL, sha TEXT NOT NULL, object_id TEXT NOT NULL UNIQUE,
            size INTEGER NOT NULL, verified INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(path,sha));
        CREATE TABLE IF NOT EXISTS large_uploads (path TEXT PRIMARY KEY, object_id TEXT NOT NULL UNIQUE,
            session TEXT, offset INTEGER NOT NULL);
    """)
    if "confirmed" not in {r[1] for r in db.execute("PRAGMA table_info(dirs)")}:
        db.execute("ALTER TABLE dirs ADD COLUMN confirmed INTEGER NOT NULL DEFAULT 0")
        with db:
            db.execute("UPDATE dirs SET confirmed=1 WHERE path='.'")
    if "ntfs_read_only" not in {r[1] for r in db.execute("PRAGMA table_info(files)")}:
        db.execute("ALTER TABLE files ADD COLUMN ntfs_read_only INTEGER")
    if "retry_at" not in {r[1] for r in db.execute("PRAGMA table_info(dirs)")}:
        db.execute("ALTER TABLE dirs ADD COLUMN retry_at REAL NOT NULL DEFAULT 0")
    return db


def enroll(db, binding):
    previous = db.execute("SELECT value FROM meta WHERE key='enrollment'").fetchone()
    if previous:
        info = json.loads(previous[0])
        if info["folder_id"] != binding["id"]:
            raise SnapshotError("enrolled destination generation changed")
        return info
    value = native_source(binding["id"], "inventory")
    rows = []
    for name, size, ticks, fid in value["files"]:
        valid = safe_relative(name) and re.fullmatch("[0-9a-f]{8}:[0-9a-f]{16}", fid)
        rows.append(
            (
                name,
                str(PurePosixPath(name).parent),
                size,
                ticks,
                fid,
                "queued" if valid else "held",
                None if valid else "special_name",
            )
        )
    for name, reason, size in value["held"]:
        rows.append(
            (name, str(PurePosixPath(name).parent), size, None, None, "held", reason)
        )
    info = {
        "contract": CONTRACT,
        "folder_id": binding["id"],
        "root_id": value["anchor"]["root_id"],
        "started": time.time(),
        "count": len(rows),
        "bytes": sum(r[2] for r in rows),
    }
    with db:
        db.executemany(
            "INSERT INTO files(path,parent,size,ticks,file_id,state,reason) VALUES(?,?,?,?,?,?,?)",
            rows,
        )
        db.executemany(
            "INSERT INTO dirs(path) VALUES(?)",
            [(p,) for p in sorted(value["directories"]) if safe_relative(p)],
        )
        db.execute(
            "INSERT INTO dirs(path,cloud_id,confirmed) VALUES(?,?,1)",
            (".", binding["id"]),
        )
        db.execute("INSERT INTO meta VALUES('enrollment',?)", (json.dumps(info),))
    save(state_root() / "enrollment.json", info)
    return info


def require_private_child(item, name, parent, *, directory=False):
    if (
        not item
        or item.get("name") != name
        or item.get("parents") != [parent]
        or item.get("trashed") is not False
        or item.get("ownedByMe") is not True
        or item.get("shared") is not False
        or item.get("driveId")
        or not re.fullmatch(r"[\w-]{10,200}", item.get("id", ""))
    ):
        raise SnapshotError("cloud_path_or_privacy_changed")
    if directory:
        if item.get("mimeType") != FOLDER:
            raise SnapshotError("cloud_name_conflict")
    elif (
        str(item.get("mimeType", "")).startswith("application/vnd.google-apps.")
        or not re.fullmatch("[0-9a-f]{64}", str(item.get("sha256Checksum", "")))
        or not str(item.get("version", "")).isdigit()
    ):
        raise SnapshotError("cloud_object_has_no_binary_checksum")
    return item


def children(drive, parent, name=None):
    query = f"'{parent}' in parents and trashed=false"
    if name is not None:
        query += " and name='" + name.replace("\\", "\\\\").replace("'", "\\'") + "'"
    params = {
        "q": query,
        "spaces": "drive",
        "pageSize": 1000,
        "fields": "nextPageToken,files(" + FIELDS + ")",
    }
    result = {}
    while True:
        body = drive.request("GET", "files", **params)
        for row in body.get("files", []):
            result.setdefault(row["name"], []).append(row)
        if not body.get("nextPageToken"):
            return result
        params["pageToken"] = body["nextPageToken"]


def parent_folder(db, drive, binding, directory):
    parent = binding["id"]
    if directory == ".":
        return parent
    if not safe_relative(directory):
        raise SnapshotError("invalid_local_path")
    path = PurePosixPath()
    for component in PurePosixPath(directory).parts:
        path /= component
        enrolled = db.execute(
            "SELECT cloud_id,confirmed FROM dirs WHERE path=?", (str(path),)
        ).fetchone()
        if enrolled is None:
            raise SnapshotError("unenrolled_local_directory")
        folder_id = enrolled[0]
        if not folder_id:
            existing = children(drive, parent, component).get(component, [])
            if len(existing) > 1:
                raise SnapshotError("cloud_name_conflict")
            folder_id = (
                require_private_child(existing[0], component, parent, directory=True)[
                    "id"
                ]
                if existing
                else drive.request("GET", "files/generateIds", count=1, space="drive")[
                    "ids"
                ][0]
            )
            with db:
                db.execute(
                    "UPDATE dirs SET cloud_id=? WHERE path=?", (folder_id, str(path))
                )
        item = drive.request(
            "GET", "files/" + folder_id, fields=FIELDS, missing_ok=True
        )
        if item is None:
            if enrolled["confirmed"]:
                raise SnapshotError("cloud_generation_missing")
            existing = children(drive, parent, component).get(component, [])
            if existing:
                raise SnapshotError("cloud_name_conflict")
            item = drive.request(
                "POST",
                "files",
                fields=FIELDS,
                body={
                    "id": folder_id,
                    "name": component,
                    "parents": [parent],
                    "mimeType": FOLDER,
                },
            )
        require_private_child(item, component, parent, directory=True)
        if not enrolled["confirmed"]:
            with db:
                db.execute("UPDATE dirs SET confirmed=1 WHERE path=?", (str(path),))
        parent = item["id"]
    return parent


def confirm_due_directory(db, drive, binding, *, empty_only=False):
    """One failed directory leaves siblings available, including at the end of the file queue."""
    from stockagent.data_sync import personal_drive_forecast as timing
    scope = 'JOIN' if empty_only else 'LEFT JOIN'
    pending = db.execute(
        f"SELECT d.path,max(d.retry_at,COALESCE(e.retry_at,0)) AS due FROM dirs d {scope} empty_dirs e "
        "ON e.path=d.path WHERE d.confirmed=0 ORDER BY due,length(d.path),d.path LIMIT 1"
    ).fetchone()
    if pending is None:
        return None
    if pending['due'] > time.time():
        return pending['due']
    before = time.monotonic()
    try:
        parent_folder(db, drive, binding, pending['path'])
    except spool.DriveDeferred:
        raise
    except SnapshotError as error:
        if str(error) not in {'cloud_name_conflict','cloud_generation_changed','cloud_generation_missing',
                              'cloud_path_or_privacy_changed','Drive HTTP 403 insufficientFilePermissions',
                              'Drive HTTP 403 myDriveHierarchyDepthLimitExceeded','Drive HTTP 403 numChildrenInNonRootLimitExceeded'}:
            raise
        with db:
            db.execute("UPDATE dirs SET retry_at=? WHERE path=?",(time.time()+300,pending['path']))
    else:
        if empty_only or db.execute("SELECT 1 FROM empty_dirs WHERE path=?",(pending['path'],)).fetchone():
            timing.record(db, "folder", 1, 0, time.monotonic() - before)
    return 0


def choose_wave(db, now):
    retry = "state IN ('queued','retry','intent','uploaded') AND retry_at<=?"
    retried = "(state='retry' OR (state IN ('intent','uploaded') AND reason IS NOT NULL))"
    pending_retry = db.execute("SELECT * FROM files WHERE "+retry+" AND "+retried+
                               " ORDER BY retry_at,path LIMIT 1",(now,)).fetchone()
    if pending_retry:
        last = db.execute("SELECT value FROM meta WHERE key='last_work_lane'").fetchone()
        fresh = db.execute("SELECT 1 FROM files WHERE "+retry+" AND NOT "+retried+" LIMIT 1",(now,)).fetchone()
        if not fresh or not last or last[0] != 'retry':
            # Give an overdue failure a bounded, independent turn. Otherwise
            # confirmed-file retries can starve new siblings (or vice versa).
            if pending_retry['state']=='retry' and pending_retry['size']>=32*1024**2:
                return [dict(pending_retry)]
            return [dict(row) for row in db.execute("SELECT * FROM files WHERE parent=? AND "+
                    retry+" AND "+retried+" ORDER BY retry_at,size DESC,path LIMIT 128",
                    (pending_retry['parent'],now))]
        retry += " AND NOT "+retried
    # Verify end-to-end resumption on the smallest large file before scheduling
    # the hundreds of GiB behind it. Committable transfers always go first.
    committable = db.execute(
        "SELECT 1 FROM files WHERE state IN ('intent','uploaded') AND retry_at<=? LIMIT 1",
        (now,),
    ).fetchone()
    if not committable and not pending_retry:
        partial = db.execute(
            "SELECT f.* FROM large_uploads l JOIN files f USING(path) WHERE l.session IS NOT NULL "
            "AND f.state IN ('queued','retry') AND f.retry_at<=? ORDER BY f.size-l.offset LIMIT 1",
            (now,),
        ).fetchone()
        if partial:
            return [dict(partial)]
    if (
        not committable and not pending_retry
        and not db.execute("SELECT 1 FROM large_uploads LIMIT 1").fetchone()
        and db.execute("SELECT 1 FROM files WHERE state='retired' LIMIT 1").fetchone()
    ):
        pilot = db.execute(
            "SELECT * FROM files WHERE state IN ('queued','retry') AND size>? AND retry_at<=? ORDER BY size,path LIMIT 1",
            (1024**3, now),
        ).fetchone()
        if pilot:
            return [dict(pilot)]
    if (
        not committable
        and db.execute("SELECT 1 FROM meta WHERE key='empty_dir_index'").fetchone()
    ):
        from stockagent.data_sync.personal_drive_forecast import next_calibration

        if calibrated := next_calibration(db):
            return calibrated
    first = db.execute(
        "SELECT parent FROM files WHERE "
        + retry
        + " ORDER BY CASE WHEN state IN ('intent','uploaded') THEN 0 WHEN size BETWEEN 67108864 AND 402653184 THEN 1 ELSE 2 END,"
        " size DESC,path LIMIT 1",
        (now,),
    ).fetchone()
    if not first:
        return []
    rows = db.execute(
        "SELECT * FROM files WHERE parent=? AND "
        + retry
        + " ORDER BY CASE WHEN state IN ('intent','uploaded') THEN 0 WHEN size BETWEEN 67108864 AND 402653184 THEN 1 ELSE 2 END,"
        " size DESC,path LIMIT 256",
        (first[0], now),
    )
    result, size = [], 0
    for row in rows:
        if result and size + row["size"] > 1024**3:
            continue
        result.append(dict(row))
        size += row["size"]
    return result


def summary(db):
    rows = db.execute(
        "SELECT state,count(*),sum(size),sum(allocated) FROM files GROUP BY state"
    )
    values = {
        r[0]: {"count": r[1], "bytes": r[2], "allocated": r[3] or 0} for r in rows
    }
    return values


def observation(
    root,
    info,
    counts,
    stage,
    *,
    active=0,
    reason=None,
    wave_bytes=0,
    wave_files=0,
    wave_started=None,
    checked_bytes=0,
    checked_files=0,
    next_try=None,
):
    save(
        root / "status.json",
        {
            "contract": CONTRACT + ".status",
            "stage": stage,
            "reason": reason,
            "observed_at_epoch": time.time(),
            "started_at_epoch": info["started"],
            "total_files": info["count"],
            "total_bytes": info["bytes"],
            "states": counts,
            "wave_bytes": wave_bytes,
            "wave_files": wave_files,
            "active_upload_bytes": min(active, wave_bytes),
            "wave_checked_bytes": checked_bytes,
            "wave_checked_files": checked_files,
            "wave_started_at_epoch": wave_started,
            "next_attempt_at_epoch": next_try,
        },
    )


def pin_local(row, root_id):
    from stockagent.data_sync.immutable_replication import open_readonly_no_symlinks

    if not safe_relative(row["path"]):
        raise SnapshotError("invalid_local_path")
    handle = os.fdopen(open_readonly_no_symlinks(SOURCE / row["path"]), "rb")
    try:
        st = os.fstat(handle.fileno())
        root_stat = SOURCE.stat()
        # DrvFS reserves low inode numbers. Calibrate against the independently
        # enrolled NTFS root and compare on the same mounted device. Retirement
        # separately requires the unmodified Windows volume+index on its handle.
        inode_offset = root_stat.st_ino - int(root_id.split(":")[1], 16)
        if (
            not stat.S_ISREG(st.st_mode)
            or st.st_nlink != 1
            or st.st_size != row["size"]
            or st.st_dev != root_stat.st_dev
            or row["file_id"][:9] != root_id[:9]
            or st.st_ino - inode_offset != int(row["file_id"].split(":")[1], 16)
            or TICKS_AT_UNIX_EPOCH + st.st_mtime_ns // 100 != row["ticks"]
        ):
            raise SnapshotError("local_generation_changed")
        return handle
    except BaseException:
        handle.close()
        raise


def sibling_copy_options(sizes):
    # A batch is a shallow directory of pinned FDs. Listing its Drive parent
    # once amortizes remote lookups for many siblings; a handful of objects
    # in a large parent is cheaper to check directly.
    small = len(sizes) >= 16 and max(sizes) < 1024**2
    lookup = ["--no-traverse"] if len(sizes) <= 8 else ["--max-depth", "1"]
    return [
        *lookup,
        "--transfers",
        "8" if small else "4",
        "--checkers",
        "8" if small else "6",
        "--drive-chunk-size",
        "8M" if small else "32M",
    ]


def copy_wave(db, drive, binding, info, rows):
    parent = parent_folder(db, drive, drive.bind(), rows[0]["parent"])
    counts = summary(db)
    totals = {
        "wave_files": len(rows),
        "wave_bytes": sum(r["size"] for r in rows),
        "wave_started": time.time(),
    }
    last_update = 0

    def progress(written):
        nonlocal last_update
        if (
            not written
            or written == totals["wave_bytes"]
            or time.monotonic() - last_update >= 10
        ):
            observation(
                state_root(), info, counts, "uploading", active=written, **totals
            )
            last_update = time.monotonic()

    prior = children(drive, parent)
    files = {}
    transfer_error = None
    with (
        ExitStack() as handles,
        tempfile.TemporaryDirectory(prefix="pinned-", dir=state_root()) as temp,
    ):
        for row in rows:
            name = PurePosixPath(row["path"]).name
            old = prior.get(name, [])
            try:
                if len(old) > 1:
                    raise SnapshotError("cloud_name_conflict")
                if old:
                    require_private_child(old[0], name, parent)
                    if (
                        int(old[0]["size"]) != row["size"]
                        or row["cloud_id"]
                        and old[0]["id"] != row["cloud_id"]
                    ):
                        raise SnapshotError("cloud_name_conflict")
                elif row["state"] == "intent" or row["cloud_id"]:
                    raise SnapshotError("cloud_generation_missing")
                try:
                    src = handles.enter_context(pin_local(row, info["root_id"]))
                except FileNotFoundError:
                    if (
                        row["state"] == "intent"
                        and old
                        and old[0]["sha256Checksum"] == row["sha"]
                    ):
                        approved_remote(old[0],row,parent)
                        if row.get("ntfs_read_only") and (old[0].get("appProperties") or {}).get("stockagentNtfsReadOnly")!="1":
                            raise SnapshotError("cloud_attributes_unconfirmed")
                        for companion in db.execute(
                            "SELECT object_id,sha,size,verified FROM companions WHERE path=?",
                            (row["path"],),
                        ):
                            folder = companion_folder(db, drive, binding)
                            obj = drive.request(
                                "GET", "files/" + companion["object_id"], fields=FIELDS
                            )
                            require_private_child(
                                obj,
                                row["cloud_id"] + "." + companion["sha"] + ".json",
                                folder,
                            )
                            if (
                                not companion["verified"]
                                or obj["sha256Checksum"] != companion["sha"]
                                or int(obj["size"]) != companion["size"]
                            ):
                                raise SnapshotError("cloud_stream_checksum_changed")
                        with db:
                            db.execute(
                                "UPDATE files SET state='absent_after_intent',reason=NULL,retired_at=? WHERE path=?",
                                (time.time(), row["path"]),
                            )
                        continue
                    raise
                resumable = row["size"] > 1024**3 or (len(rows)==1 and row["state"]=="retry"
                                                       and row["size"]>=32*1024**2)
                if not old and resumable:
                    from stockagent.data_sync.personal_drive_resumable import upload

                    # Large files occupy their own wave. The fixed Drive ID and
                    # resumable session survive host restarts and quota pauses.
                    try:
                        upload(db, drive, row, parent, src, progress)
                    except (SnapshotError, requests.RequestException) as error:
                        transfer_error = (
                            "provider_quota"
                            if isinstance(error, spool.DriveDeferred)
                            else "upload_retry"
                        )
                elif not old:
                    # rclone can follow only these private links to already-open
                    # regular files. No personal directory is traversed by rclone.
                    (Path(temp) / name).symlink_to(
                        f"/proc/{os.getpid()}/fd/{src.fileno()}"
                    )
                files[name] = row
            except spool.DriveDeferred:
                raise
            except (OSError, SnapshotError) as exc:
                why = (
                    str(exc) if isinstance(exc, SnapshotError) else "local_unavailable"
                )
                state = "retry" if why == "local_unavailable" else "held"
                with db:
                    db.execute(
                        "UPDATE files SET state=?,reason=?,retry_at=? WHERE path=?",
                        (state, why, time.time() + 300, row["path"]),
                    )
        if any(Path(temp).iterdir()):
            progress(0)
            quota_project = (
                drive.quota_headers[-1].split(":", 1)[1].strip()
                if drive.quota_headers
                else None
            )
            client = spool.RcloneDrive(
                drive.transport.command[0],
                drive.config,
                drive.transport.remote[:-1],
                NAME,
                pinned_root=True,
                root_folder_id=parent,
                quota_project=quota_project,
            )
            try:
                client._copy(
                    [
                        "copy",
                        temp,
                        client.remote,
                        "--copy-links",
                        "--ignore-existing",
                        "--immutable",
                        "--drive-skip-shortcuts",
                        "--drive-stop-on-upload-limit",
                        *sibling_copy_options(
                            [
                                row["size"]
                                for name, row in files.items()
                                if name not in prior
                            ]
                        ),
                    ],
                    progress,
                )
            except SnapshotError as error:
                transfer_error = (
                    "provider_quota"
                    if isinstance(error, spool.DriveDeferred)
                    else "upload_retry"
                )
    # Independent provider metadata is required even for an existing file
    # which the transport skipped entirely. No payload download is necessary.
    after = children(drive, parent)
    with db:
        for name, row in files.items():
            matches = after.get(name, [])
            try:
                if not matches and transfer_error:
                    db.execute(
                        "UPDATE files SET state='retry',reason=?,retry_at=? WHERE path=?",
                        (transfer_error, time.time() + 300, row["path"]),
                    )
                    continue
                if len(matches) != 1:
                    raise SnapshotError("cloud_name_conflict")
                item = require_private_child(matches[0], name, parent)
                if (
                    int(item["size"]) != row["size"]
                    or row["cloud_id"]
                    and item["id"] != row["cloud_id"]
                    or row["sha"]
                    and item["sha256Checksum"] != row["sha"]
                ):
                    raise SnapshotError("cloud_name_conflict")
                db.execute(
                    "UPDATE files SET state='uploaded', reason=NULL, cloud_id=?, sha=?, version=? WHERE path=?",
                    (item["id"], item["sha256Checksum"], item["version"], row["path"]),
                )
            except SnapshotError as exc:
                db.execute(
                    "UPDATE files SET state='held',reason=? WHERE path=?",
                    (str(exc), row["path"]),
                )
    observation(state_root(), info, summary(db), "verifying", **totals)
    return transfer_error


def check_source_owner(binding, info, *, native_session=None):
    if native_session is None:
        anchor = native_source(binding["id"], "check")
    else:
        from stockagent.data_sync.benchmark_duplicates import _send, _response
        with native_session() as proc:
            token = uuid.uuid4().hex
            _send(proc, json.dumps({'action':'source_check','folder_id':binding['id'],'token':token}))
            anchor = _response(proc,90)
            if anchor.get('state') != 'source_checked' or anchor.get('token') != token:
                raise SnapshotError('native_source_check_unconfirmed')
    if anchor.get("root_id") != info["root_id"]:
        raise SnapshotError("local_generation_changed")
    config = Path("/root/.local/state/syncthing/config.xml")
    for folder in ET.parse(config).getroot().findall("folder"):
        candidate = Path(folder.attrib["path"]).expanduser().resolve()
        alternate = Path("/srv/stockagent-d-volume")
        if candidate.is_relative_to(alternate):
            candidate = Path("/mnt/d") / candidate.relative_to(alternate)
        if candidate.is_relative_to(SOURCE) or SOURCE.is_relative_to(candidate):
            raise SnapshotError("local_sync_owner_changed")


def approved_remote(item, row, parent):
    item = require_private_child(item, PurePosixPath(row["path"]).name, parent)
    # Drive's monotonically increasing version also covers metadata changes
    # after upload. The byte identity is the provider SHA plus length and ID.
    if (
        item["id"] != row["cloud_id"]
        or int(item["version"]) < int(row["version"])
        or int(item["size"]) != row["size"]
        or item["sha256Checksum"] != row["sha"]
    ):
        raise SnapshotError("cloud_generation_changed")


def preserve_readonly(drive, item, row, parent):
    """Keep the Windows attribute on the exact private cloud object before unlink."""
    approved_remote(item, row, parent)
    mark = "stockagentNtfsReadOnly"
    if (item.get("appProperties") or {}).get(mark) == "1":
        return item
    saved = drive.request("PATCH", "files/" + row["cloud_id"], fields=FIELDS,
                          body={"appProperties": {mark: "1"}})
    approved_remote(saved, row, parent)
    if (saved.get("appProperties") or {}).get(mark) != "1":
        raise SnapshotError("cloud_attributes_unconfirmed")
    return saved


def stream_document(row, streams):
    if not isinstance(streams, list) or len(streams) > 32:
        raise SnapshotError("invalid_stream_evidence")
    names = set()
    total_bytes = 0
    for item in streams:
        if not isinstance(item, dict) or set(item) != {"name", "size", "data"}:
            raise SnapshotError("invalid_stream_evidence")
        name = item["name"]
        if (
            not isinstance(name, str)
            or not name
            or len(name) > 255
            or re.search(r"[:/\\\x00-\x1f]", name)
            or name.casefold() in names
            or type(item["size"]) is not int
            or not 0 <= item["size"] <= 1024**2
        ):
            raise SnapshotError("invalid_stream_evidence")
        raw = base64.b64decode(item["data"], validate=True)
        if len(raw) != item["size"]:
            raise SnapshotError("invalid_stream_evidence")
        names.add(name.casefold())
        total_bytes += len(raw)
    if total_bytes > 1024**2:
        raise SnapshotError("large_named_stream")
    return json.dumps(
        {
            "contract": CONTRACT + ".ntfs-streams",
            "file_id": row["cloud_id"],
            "relative_path": row["path"],
            "file_sha256": row["sha"],
            "file_bytes": row["size"],
            "streams": sorted(streams, key=lambda s: s["name"]),
        },
        sort_keys=True,
        ensure_ascii=True,
        separators=(",", ":"),
    ).encode()


def companion_folder(db, drive, binding):
    record = db.execute(
        "SELECT value FROM meta WHERE key='companion_folder'"
    ).fetchone()
    if record:
        enrolled = json.loads(record[0])
    else:
        name = "__StockAgent_NTFS_streams"
        # Keep the helper collection distinguishable from every enrolled source
        # directory or file and every other existing My Drive child.
        while db.execute(
            "SELECT 1 FROM dirs WHERE path=? COLLATE NOCASE UNION SELECT 1 FROM files WHERE path=? COLLATE NOCASE",
            (name, name),
        ).fetchone() or children(drive, binding["id"], name).get(name):
            name += "_"
        enrolled = {
            "name": name,
            "id": drive.request("GET", "files/generateIds", count=1, space="drive")[
                "ids"
            ][0],
        }
        with db:
            db.execute(
                "INSERT INTO meta VALUES('companion_folder',?)", (json.dumps(enrolled),)
            )
    item = drive.request(
        "GET", "files/" + enrolled["id"], fields=FIELDS, missing_ok=True
    )
    if item is None:
        item = drive.request(
            "POST",
            "files",
            fields=FIELDS,
            body={
                "id": enrolled["id"],
                "name": enrolled["name"],
                "mimeType": FOLDER,
                "parents": [binding["id"]],
                "appProperties": {"stockagentMigration": "ntfs-stream-companions-v1"},
            },
        )
    require_private_child(item, enrolled["name"], binding["id"], directory=True)
    if (
        item.get("appProperties", {}).get("stockagentMigration")
        != "ntfs-stream-companions-v1"
    ):
        raise SnapshotError("cloud_path_or_privacy_changed")
    return item["id"]


def preserve_streams(db, drive, binding, row, streams):
    payload = stream_document(row, streams)
    digest = hashlib.sha256(payload).hexdigest()
    name = row["cloud_id"] + "." + digest + ".json"
    folder = companion_folder(db, drive, binding)
    saved = db.execute(
        "SELECT object_id FROM companions WHERE path=? AND sha=?", (row["path"], digest)
    ).fetchone()
    if saved:
        file_id = saved[0]
    else:
        file_id = drive.request("GET", "files/generateIds", count=1, space="drive")[
            "ids"
        ][0]
        with db:
            db.execute(
                "INSERT INTO companions(path,sha,object_id,size) VALUES(?,?,?,?)",
                (row["path"], digest, file_id, len(payload)),
            )
    result = drive.request("GET", "files/" + file_id, fields=FIELDS, missing_ok=True)
    if result is None:
        boundary = "stockagent_" + uuid.uuid4().hex
        marker = b"--" + boundary.encode()
        metadata_bytes = json.dumps(
            {
                "id": file_id,
                "name": name,
                "parents": [folder],
                "mimeType": "application/json",
            }
        ).encode()
        body = (
            marker
            + b"\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"
            + metadata_bytes
            + b"\r\n"
            + marker
            + b"\r\nContent-Type: application/json\r\n\r\n"
            + payload
            + b"\r\n"
            + marker
            + b"--\r\n"
        )
        response = drive.session.post(
            "https://www.googleapis.com/upload/drive/v3/files",
            params={"uploadType": "multipart", "fields": "id"},
            data=body,
            headers={"Content-Type": "multipart/related; boundary=" + boundary},
            timeout=(10, 60),
            allow_redirects=False,
        )
        if response.status_code not in (200, 201, 409):
            raise SnapshotError("private_stream_upload_retry")
        result = drive.request("GET", "files/" + file_id, fields=FIELDS)
    require_private_child(result, name, folder)
    if (
        result["id"] != file_id
        or result["sha256Checksum"] != digest
        or int(result["size"]) != len(payload)
    ):
        raise SnapshotError("cloud_stream_checksum_changed")
    with db:
        db.execute(
            "UPDATE companions SET verified=1 WHERE path=? AND sha=?",
            (row["path"], digest),
        )


@contextmanager
def reuse_native_verifier():
    """Reuse the Windows verifier only between fully closed file transactions."""
    from stockagent.data_sync.benchmark_duplicates import native_owner

    proc = None
    with ExitStack() as opened:
        @contextmanager
        def borrow():
            nonlocal proc
            if proc is None or proc.poll() is not None:
                opened.close()
                proc = opened.enter_context(native_owner(personal_drive=True))
            try:
                yield proc
            except BaseException:
                # A failed check may still own a pending NTFS handle. EOF
                # closes it without granting a commit to the following wave.
                proc = None
                opened.close()
                raise
        yield borrow


def retire_wave(db, drive, binding, info, directory, *, apply, selected=None, native_session=None):
    from stockagent.data_sync.benchmark_duplicates import native_owner, _send, _response
    from stockagent.data_sync.materialized_cache import process_references_many

    condition = "parent=? AND state='uploaded' AND retry_at<=?"
    parameters = [directory,time.time()]
    if selected is not None:
        if not selected or len(selected)>256:
            return 0
        condition += " AND path IN ("+','.join('?' for _ in selected)+")"
        parameters.extend(selected)
    rows = [dict(r) for r in db.execute("SELECT * FROM files WHERE "+condition+
                                        " ORDER BY size DESC,path LIMIT 256",parameters)]
    if not rows:
        return 0
    check_source_owner(binding, info, **({'native_session':native_session} if native_session else {}))
    parent = parent_folder(db, drive, drive.bind(), directory)
    # This scan sees WSL aliases; the Windows handle below separately excludes
    # open writers/readers and binds the deletion to the same NTFS file index.
    paths = [SOURCE / r["path"] for r in rows]
    if process_references_many(paths):
        eligible = []
        for row, path in zip(rows, paths):
            if process_references_many([path]):
                with db:
                    db.execute(
                        "UPDATE files SET retry_at=?,reason='local_open' WHERE path=?",
                        (time.time() + 120, row["path"]),
                    )
            else:
                eligible.append(row)
        rows = eligible
        if not rows:
            return 0
    metadata = children(drive, parent)
    checked = time.monotonic()
    accepted = 0
    initial_counts = summary(db)
    last_heartbeat = 0
    totals = {
        "wave_files": len(rows),
        "wave_bytes": sum(r["size"] for r in rows),
        "wave_started": time.time(),
    }
    checked_bytes = 0
    with (native_session() if native_session else native_owner(personal_drive=True)) as proc:
        for row in rows:
            name = PurePosixPath(row["path"]).name
            matches = metadata.get(name, [])
            try:
                if len(matches) != 1:
                    raise SnapshotError("cloud_name_conflict")
                approved_remote(matches[0], row, parent)
            except SnapshotError as exc:
                with db:
                    db.execute(
                        "UPDATE files SET state='held',reason=? WHERE path=?",
                        (str(exc), row["path"]),
                    )
                continue
            token = uuid.uuid4().hex
            _send(
                proc,
                json.dumps(
                    {
                        "action": "check",
                        "include_streams": True,
                        "token": token,
                        **{
                            k: row[k]
                            for k in ("path", "size", "sha", "file_id", "ticks")
                        },
                    }
                ),
            )
            verified = _response(
                proc,
                timeout=max(180, row["size"] // (1024**2) + 120),
                limit=2 * 1024**2,
            )
            while verified.get("state") == "hashing":
                amount = verified.get("bytes")
                if (
                    verified.get("token") != token
                    or type(amount) is not int
                    or not 0 <= amount <= row["size"]
                ):
                    raise SnapshotError("native_receipt_mismatch")
                observation(
                    state_root(),
                    info,
                    summary(db),
                    "verifying",
                    checked_bytes=checked_bytes + amount,
                    checked_files=accepted,
                    **totals,
                )
                verified = _response(proc, timeout=180, limit=2 * 1024**2)
            if verified.get("token") != token:
                raise SnapshotError("native_receipt_mismatch")
            if verified.get("state") == "protected":
                why = verified.get("reason")
                transient = why in (
                    "local_open_or_generation",
                    "streams_unavailable",
                    "stream_open_busy",
                    "local_open",
                    "local_windows_error",
                )
                with db:
                    db.execute(
                        "UPDATE files SET state=?,reason=?,retry_at=? WHERE path=?",
                        (
                            "uploaded" if transient else "held",
                            why,
                            time.time() + 600,
                            row["path"],
                        ),
                    )
                continue
            if (
                verified.get("state") != "verified"
                or type(verified.get("read_only")) is not bool
                or type(verified.get("allocated")) is not int
                or verified["allocated"] < 0
            ):
                raise SnapshotError("native_receipt_mismatch")
            if not isinstance(verified.get("streams"), list):
                raise SnapshotError("invalid_stream_evidence")
            if verified["streams"] and apply:
                preserve_streams(db, drive, binding, row, verified["streams"])
            # If hashing took time, refresh the folder chain and authoritative
            # metadata before committing the open handle. An exception closes
            # the helper's stdin; it cannot unlink without the matching token.
            if time.monotonic() - checked > 30:
                parent = parent_folder(db, drive, drive.bind(), directory)
                metadata = children(drive, parent)
                fresh = metadata.get(name, [])
                if len(fresh) != 1:
                    raise SnapshotError("cloud_name_conflict")
                approved_remote(fresh[0], row, parent)
                checked = time.monotonic()
            readonly = verified["read_only"]
            if apply:
                if readonly:
                    metadata[name][0] = preserve_readonly(drive,metadata[name][0],row,parent)
                with db:
                    db.execute(
                        "UPDATE files SET state='intent',reason=NULL,version=?,ntfs_read_only=? WHERE path=? AND state='uploaded'",
                        (metadata[name][0]["version"], int(readonly), row["path"]),
                    )
            decision = ("commit-readonly " if readonly else "commit ") if apply else "retain "
            _send(proc, decision + token)
            receipt = _response(proc)
            if (
                apply
                and receipt.get("token") == token
                and receipt.get("state") == "protected"
            ):
                # An inconclusive unlink retains its durable intent. Its next
                # check reconciles the exact name and provider object. Other
                # proven files in this wave can still release their allocations.
                with db:
                    db.execute(
                        "UPDATE files SET reason=?,retry_at=? WHERE path=? AND state='intent'",
                        (receipt.get("reason") or "native_retirement_unconfirmed", time.time() + 120, row["path"]),
                    )
                continue
            if receipt.get("token") != token or receipt.get("state") != (
                "retired" if apply else "retained"
            ):
                raise SnapshotError("native_retirement_unconfirmed")
            if apply:
                if receipt.get("allocated") != verified["allocated"]:
                    raise SnapshotError("native_receipt_mismatch")
                with db:
                    db.execute(
                        "UPDATE files SET state='retired',allocated=?,retired_at=?,reason=NULL WHERE path=? AND state='intent'",
                        (receipt["allocated"], time.time(), row["path"]),
                    )
            accepted += 1
            checked_bytes += row["size"]
            if time.monotonic() - last_heartbeat >= 15:
                observation(
                    state_root(),
                    info,
                    summary(db) if apply else initial_counts,
                    "retiring" if apply else "verifying",
                    checked_bytes=checked_bytes,
                    checked_files=accepted,
                    **totals,
                )
                last_heartbeat = time.monotonic()
        if native_session is None:
            _send(proc, '{"action":"finish"}')
    observation(
        state_root(),
        info,
        summary(db),
        "retiring" if apply else "verifying",
        checked_bytes=checked_bytes,
        checked_files=accepted,
        **totals,
    )
    return accepted


def run_owner(*, seconds=1800):
    from stockagent.data_sync.benchmark_duplicates import NativeVerifierUnavailable
    from stockagent.data_sync import personal_drive_forecast as timing

    root = state_root()
    with _try_publication_lock(root / "owner.lock"), closing(database(root)) as db, reuse_native_verifier() as verifier:
        inputs = (
            Path(__file__),
            Path(__file__).with_name("personal_drive_resumable.py"),
            Path(__file__).with_name("personal_drive_forecast.py"),
            Path(__file__).with_name("benchmark_duplicates.py"),
            REPO / "scripts/personal_drive_pinned_streams.cs",
            REPO / "scripts/retire_personal_drive_copy.ps1",
            REPO / "scripts/retire_windows_download_archive.ps1",
            REPO / "scripts/personal_drive_source_windows.py",
        )

        def input_signature():
            return [
                (s.st_ino, s.st_size, s.st_mtime_ns) for s in map(Path.stat, inputs)
            ]

        loaded = input_signature()
        saved = db.execute("SELECT value FROM meta WHERE key='enrollment'").fetchone()
        if not saved:
            raise SnapshotError("no fixed personal source inventory is enrolled")
        info = json.loads(saved[0])
        timing.initialize(db)
        for directory in root.glob("pinned-*"):
            if directory.is_symlink() or not directory.is_dir():
                continue
            links = list(directory.iterdir())
            if all(
                p.is_symlink()
                and re.fullmatch(r"/proc/[0-9]+/fd/[0-9]+", os.readlink(p))
                for p in links
            ):
                for link in links:
                    link.unlink()
                directory.rmdir()
        if not db.execute(
            "SELECT 1 FROM meta WHERE key='named_stream_support_v1'"
        ).fetchone():
            with db:
                db.execute(
                    "UPDATE files SET state='uploaded',retry_at=0,reason=NULL WHERE state='held' AND reason='alternate_streams' AND cloud_id IS NOT NULL"
                )
                db.execute("INSERT INTO meta VALUES('named_stream_support_v1','1')")
        ready = (
            regular_document(root / "status.json")
            if (root / "status.json").exists()
            else {}
        )
        if (
            ready.get("stage") in ("waiting", "held")
            and ready.get("reason") != "upload_retry"
            and (ready.get("next_attempt_at_epoch") or 0) > time.time()
            or (root / "completed.json").exists()
        ):
            return
        deadline = time.monotonic() + seconds
        try:
            drive = Drive()
            binding = drive.bind()
            if info["folder_id"] != binding["id"]:
                raise SnapshotError("cloud_generation_changed")
            check_source_owner(binding, info, native_session=verifier)
            reconnected = False
            while time.monotonic() < deadline:
                if input_signature() != loaded:
                    # Give the next timer invocation the entire new protocol at
                    # a closed transaction boundary instead of mixing workers.
                    break
                rows = choose_wave(db, time.time())
                if not rows:
                    counts = summary(db)
                    retry = db.execute(
                        "SELECT min(retry_at) FROM files WHERE state IN ('queued','retry','intent','uploaded')"
                    ).fetchone()[0]
                    if retry is not None:
                        observation(
                            root,
                            info,
                            counts,
                            "waiting",
                            reason="source_retry",
                            next_try=max(retry, time.time() + 15),
                        )
                        return
                    directory_retry = confirm_due_directory(db, drive, binding)
                    if directory_retry:
                        observation(root, info, counts, "waiting", reason="source_retry", next_try=directory_retry)
                        return
                    if directory_retry is not None:
                        observation(root, info, counts, "folders")
                        continue
                    if counts.get("held", {}).get("count", 0):
                        observation(
                            root,
                            info,
                            counts,
                            "held",
                            reason="protected_files",
                            next_try=time.time() + 3600,
                        )
                    else:
                        observation(root, info, counts, "completed")
                        save(
                            root / "completed.json",
                            {
                                "contract": CONTRACT + ".complete",
                                "folder_id": binding["id"],
                                "observed_at_epoch": time.time(),
                                "states": counts,
                            },
                        )
                    return
                why = None
                wave_start = time.monotonic()
                lane = 'retry' if any(r['state']=='retry' or r['reason'] for r in rows) else 'fresh'
                with db:
                    db.execute("INSERT OR REPLACE INTO meta VALUES('last_work_lane',?)",(lane,))
                try:
                    if any(r["state"] != "uploaded" for r in rows):
                        why = copy_wave(db, drive, binding, info, rows)
                    retired = retire_wave(
                        db, drive, binding, info, rows[0]["parent"], apply=True,
                        selected=[r['path'] for r in rows], native_session=verifier
                    )
                    # Measure completed transactions. Refreshing an unchanged
                    # failed intent is not evidence of another successful wave.
                    if retired:
                        with db:
                            db.execute("INSERT OR REPLACE INTO meta VALUES('stalled_retire_waves','0')")
                    elif db.execute("SELECT 1 FROM files WHERE parent=? AND state IN ('intent','uploaded') AND reason IS NOT NULL LIMIT 1",
                                    (rows[0]['parent'],)).fetchone():
                        with db:
                            db.execute("INSERT INTO meta VALUES('stalled_retire_waves','1') ON CONFLICT(key) "
                                       "DO UPDATE SET value=CAST(value AS INTEGER)+1")
                    timing.record_files(
                        db, rows, retired, time.monotonic() - wave_start
                    )
                    if retired:
                        from stockagent.data_sync.archive_capacity_recovery import (
                            wake_consumer,
                        )

                        wake_consumer("stockagent-prepared-stream-install.service")
                        confirm_due_directory(db, drive, binding, empty_only=True)
                    save(root / "forecast.json", timing.forecast(db, info["started"]))
                    reconnected = False
                except NativeVerifierUnavailable:
                    if reconnected or why == "provider_quota":
                        raise
                    # The borrow is closed. Reselect from durable uploaded/intent
                    # rows; a missing local name is reconciled with its Drive ID.
                    # No command for the interrupted NTFS handle is repeated.
                    reconnected = True
                    observation(root, info, summary(db), "scheduled", reason="windows_bridge_startup",
                                next_try=time.time())
                    continue
                except SnapshotError as problem:
                    if str(problem) not in {
                        "cloud_name_conflict",
                        "cloud_path_or_privacy_changed",
                        "cloud_generation_missing",
                    }:
                        raise
                    with db:
                        db.executemany(
                            "UPDATE files SET state='held',reason=? WHERE path=? AND state NOT IN ('retired','absent_after_intent')",
                            [(str(problem), r["path"]) for r in rows],
                        )
                if why == "provider_quota":
                    observation(
                        root,
                        info,
                        summary(db),
                        "waiting",
                        reason=why,
                        next_try=time.time() + 300,
                    )
                    return
            observation(root, info, summary(db), "scheduled", next_try=time.time() + 15)
        except (
            SnapshotError,
            OSError,
            ValueError,
            sqlite3.Error,
            subprocess.SubprocessError,
            requests.RequestException,
        ) as error:
            from stockagent.data_sync.windows_cold_io import _NO_INTEROP_MESSAGE
            category = "owner_retry"
            if (
                isinstance(error, spool.DriveDeferred)
                or "rateLimitExceeded" in str(error)
                or "HTTP 429" in str(error)
            ):
                category = "provider_quota"
            elif isinstance(error, NativeVerifierUnavailable) or str(error) == _NO_INTEROP_MESSAGE:
                category = "windows_bridge_startup"
            elif str(error) in (
                "local_generation_changed",
                "local_sync_owner_changed",
                "cloud_generation_changed",
                "native_receipt_mismatch",
                "native_source_check_unconfirmed",
            ):
                category = str(error)
            # Preserve the diagnostic privately and only expose a reason code.
            safe_detail = (
                str(error)
                if isinstance(error, SnapshotError) and "https://" not in str(error)
                else category
            )
            # Locate a timeout without exposing the request URL, file, token,
            # exception arguments or the private source/Drive identity.
            locations = []
            frame = error.__traceback__
            while frame is not None:
                code = frame.tb_frame.f_code
                name = Path(code.co_filename)
                if name.is_relative_to(REPO):
                    locations.append(f'{name.stem}.{code.co_name}:{frame.tb_lineno}')
                frame = frame.tb_next
            save(
                root / "last-error.json",
                {
                    "observed_at_epoch": time.time(),
                    "type": type(error).__name__,
                    "sites": locations[-3:],
                    "detail": safe_detail[:800],
                },
            )
            observation(
                root,
                info,
                summary(db),
                "waiting",
                reason=category,
                next_try=time.time() + (30 if category == "windows_bridge_startup" else 60),
            )
            raise
