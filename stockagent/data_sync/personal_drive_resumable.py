"""Persist the provider's acknowledged byte offset for large personal Drive uploads."""

import re
from urllib.parse import urlsplit

from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.drive_migration_spool import DriveDeferred


CHUNK = 32 * 1024**2


def check_quota(response):
    """A forbidden file and a quota response have different retry scopes."""
    if response.status_code == 429:
        raise DriveDeferred("Drive request rate limit reached")
    if response.status_code != 403:
        return
    try:
        entries = response.json()["error"]["errors"]
        reasons = {item.get("reason") for item in entries if isinstance(item, dict)}
    except (AttributeError, KeyError, TypeError, ValueError):
        reasons = set()
    if reasons.intersection({"rateLimitExceeded", "userRateLimitExceeded", "dailyLimitExceeded",
                             "storageQuotaExceeded"}):
        raise DriveDeferred("Drive upstream request or storage quota reached")


def session_uri(value):
    url = urlsplit(value)
    if (
        url.scheme != "https"
        or url.netloc != "www.googleapis.com"
        or url.path != "/upload/drive/v3/files"
        or not url.query
        or url.fragment
    ):
        raise SnapshotError("unrecognized_drive_resumable_session")
    return value


def position(response, size):
    if response.status_code in (200, 201):
        return size
    if response.status_code == 308:
        extent = response.headers.get("Range")
        if not extent:
            return 0
        match = re.fullmatch(r"bytes=0-([0-9]+)", extent)
        if not match or int(match[1]) >= size:
            raise SnapshotError("invalid_drive_upload_range")
        return int(match[1]) + 1
    check_quota(response)
    raise SnapshotError("drive_resumable_retry")


def upload(db, drive, row, parent, src, progress):
    size, name = row["size"], row["path"].rsplit("/", 1)[-1]
    prior = db.execute(
        "SELECT object_id,session FROM large_uploads WHERE path=?", (row["path"],)
    ).fetchone()
    if prior:
        file_id, uri = prior
        finished = drive.request(
            "GET", "files/" + file_id, fields="id,trashed,parents,size", missing_ok=True
        )
        if finished:
            if (
                finished.get("trashed") is not False
                or finished.get("parents") != [parent]
                or int(finished["size"]) != size
            ):
                raise SnapshotError("cloud_generation_changed")
            progress(size)
            return
    else:
        file_id = drive.request("GET", "files/generateIds", count=1, space="drive")[
            "ids"
        ][0]
        uri = None
        with db:
            db.execute(
                "INSERT INTO large_uploads(path,object_id,offset) VALUES(?,?,0)",
                (row["path"], file_id),
            )
    if uri:
        probe = drive.session.put(
            session_uri(uri),
            headers={"Content-Range": f"bytes */{size}", "Content-Length": "0"},
            data=b"",
            timeout=(10, 45),
            allow_redirects=False,
        )
        if probe.status_code in (404, 410):
            uri = None
        else:
            offset = position(probe, size)
    if not uri:
        start = drive.session.post(
            "https://www.googleapis.com/upload/drive/v3/files",
            params={"uploadType": "resumable", "fields": "id"},
            json={"id": file_id, "name": name, "parents": [parent]},
            headers={
                "X-Upload-Content-Length": str(size),
                "X-Upload-Content-Type": "application/octet-stream",
            },
            timeout=(10, 45),
            allow_redirects=False,
        )
        check_quota(start)
        if start.status_code not in (200, 201) or not start.headers.get("Location"):
            raise SnapshotError("drive_resumable_retry")
        uri = session_uri(start.headers["Location"])
        offset = 0
    # The session URI is a private upload credential. It stays in the local
    # owner-only database and is discarded once the object is confirmed.
    with db:
        db.execute(
            "UPDATE large_uploads SET session=?,offset=? WHERE path=?",
            (uri, offset, row["path"]),
        )
    progress(offset)
    while offset < size:
        src.seek(offset)
        count = min(CHUNK, size - offset)
        chunk = src.read(count)
        if len(chunk) != count:
            raise SnapshotError("local_generation_changed")
        response = drive.session.put(
            uri,
            data=chunk,
            headers={
                "Content-Type": "application/octet-stream",
                "Content-Length": str(count),
                "Content-Range": f"bytes {offset}-{offset + count - 1}/{size}",
            },
            timeout=(12, 180),
            allow_redirects=False,
        )
        if response.status_code == 401:
            drive.refresh()
            raise SnapshotError("drive_resumable_retry")
        acknowledged = position(response, size)
        if not offset < acknowledged <= offset + count:
            raise SnapshotError("invalid_drive_upload_range")
        offset = acknowledged
        with db:
            db.execute(
                "UPDATE large_uploads SET offset=? WHERE path=?", (offset, row["path"])
            )
        progress(offset)
    completed = drive.request(
        "GET", "files/" + file_id, fields="id,parents,trashed,size"
    )
    if (
        completed["parents"] != [parent]
        or completed.get("trashed") is not False
        or int(completed["size"]) != size
    ):
        raise SnapshotError("cloud_generation_changed")
    with db:
        db.execute("UPDATE large_uploads SET session=NULL WHERE path=?", (row["path"],))
