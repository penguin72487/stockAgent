import base64
import json
import os
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path

import pytest

from stockagent.data_sync import benchmark_duplicates, materialized_cache
from stockagent.data_sync import personal_drive_offload as off
from stockagent.data_sync import storage_progress
from scripts.personal_drive_source_windows import matching_streamed_folders


@pytest.mark.parametrize('folder', ['same', 'local-id', 'cloud-id', 'duplicate', 'missing', 'filtered', 'orphan'])
def test_streamed_folder_lookup_preserves_both_original_identities(folder):
    with closing(sqlite3.connect(':memory:')) as db:
        db.executescript('''CREATE TABLE items(stable_id INTEGER PRIMARY KEY,id TEXT UNIQUE,local_title TEXT,
          is_folder INTEGER,trashed INTEGER,is_owner INTEGER);
          CREATE TABLE stable_ids(stable_id INTEGER PRIMARY KEY,cloud_id TEXT);
          CREATE INDEX ids_cloud ON stable_ids(cloud_id);''')
        for n,(local,cloud,title,is_dir,trash,owner) in enumerate([
            ('same','same','googlesync',1,0,1),('local-id','cloud-id','googlesync',1,0,1),
            ('duplicate','cloud-2','googlesync',1,0,1),('alias','duplicate','googlesync',1,0,1),
            ('filtered','wrong','elsewhere',1,0,1),('wrong2','filtered','googlesync',1,1,1),
            ('wrong3','filtered','googlesync',0,0,1),('wrong4','filtered','googlesync',1,0,0),
            ('orphan',None,'googlesync',1,0,1)]):
            db.execute('INSERT INTO items VALUES(?,?,?,?,?,?)',(n,local,title,is_dir,trash,owner))
            if cloud is not None:
                db.execute('INSERT INTO stable_ids VALUES(?,?)',(n,cloud))
        previous = db.execute("""SELECT i.id,s.cloud_id FROM items i LEFT JOIN stable_ids s USING(stable_id)
            WHERE i.local_title='googlesync' AND i.is_folder=1 AND i.trashed=0 AND i.is_owner=1""")
        assert matching_streamed_folders(db,folder)==sum(folder in row for row in previous)


def binary(row, *, parent="private-parent", **change):
    return {
        "id": row["cloud_id"],
        "name": Path(row["path"]).name,
        "parents": [parent],
        "trashed": False,
        "shared": False,
        "ownedByMe": True,
        "mimeType": "application/octet-stream",
        "size": str(row["size"]),
        "sha256Checksum": row["sha"],
        "version": "10",
        **change,
    }


@pytest.fixture
def row():
    return {
        "path": "中文/a.bin",
        "size": 7,
        "sha": "1" * 64,
        "cloud_id": "private-file-id",
        "version": "7",
        "ticks": 234,
        "file_id": "00000012:0000000000000009",
    }


@pytest.mark.parametrize(
    "value", ["../outside", "a//b", "/a", "x:y", "a\\b", ".", "a.", "a/b\n"]
)
def test_paths_cannot_escape_exact_folder(value):
    assert not off.safe_relative(value)
    assert off.safe_relative("中文/it's a file.bin")


@pytest.mark.parametrize(
    "change",
    [
        {"shared": True},
        {"trashed": True},
        {"ownedByMe": False},
        {"parents": ["other"]},
        {"size": "8"},
        {"id": "another-file-id"},
        {"sha256Checksum": "2" * 64},
        {"version": "6"},
        {"mimeType": "application/vnd.google-apps.shortcut"},
    ],
)
def test_cloud_binding_guards_content_identity_and_privacy(row, change):
    with pytest.raises(off.SnapshotError):
        off.approved_remote(binary(row, **change), row, "private-parent")
    off.approved_remote(binary(row, version="99"), row, "private-parent")


def test_pin_uses_same_drvfs_mapping_and_original_clock(tmp_path, monkeypatch):
    monkeypatch.setattr(off, "SOURCE", tmp_path)
    path = tmp_path / "檔案"
    path.write_bytes(b"abc")
    st = path.stat()
    root_id = f"abcd1234:{tmp_path.stat().st_ino - 2:016x}"
    row = {
        "path": path.name,
        "size": 3,
        "file_id": f"abcd1234:{st.st_ino - 2:016x}",
        "ticks": off.TICKS_AT_UNIX_EPOCH + st.st_mtime_ns // 100,
    }
    with off.pin_local(row, root_id) as source:
        assert source.read() == b"abc"
    with pytest.raises(off.SnapshotError):
        off.pin_local({**row, "ticks": row["ticks"] + 1}, root_id)
    os.link(path, tmp_path / "link")
    with pytest.raises(off.SnapshotError):
        off.pin_local(row, root_id)


def test_dense_siblings_share_one_listing_and_large_transfers_stay_bounded():
    dense = off.sibling_copy_options([1024] * 96)
    assert "--no-traverse" not in dense and dense[dense.index("--max-depth") + 1] == "1"
    assert dense[dense.index("--transfers") + 1] == "8"
    large = off.sibling_copy_options([500 * 1024**2])
    assert "--no-traverse" in large and large[large.index("--transfers") + 1] == "4"


def test_readonly_windows_check_recovers_startup_without_replaying_a_retirement(
    monkeypatch,
):
    from stockagent.data_sync import workspace_volume

    calls = []

    def native(script, *, request, timeout, retry_after=None):
        calls.append((request["action"], timeout, retry_after))
        if len(calls) == 1:
            raise workspace_volume._WorkspaceBridgeStartup(
                "WSL ERROR: UtilAcceptVsock: accept4 failed 110", "original-bridge")
        return {"root_id": "enrolled-root"}

    monkeypatch.setattr(workspace_volume, "native", native)
    assert (
        off.native_source("registered-folder-id", "check")["root_id"] == "enrolled-root"
    )
    assert calls == [("check", 90, None), ("check", 90, "original-bridge")]


def test_named_stream_is_reconstructible_and_rejects_ambiguous_names(row):
    payload = b"[ZoneTransfer]\r\nZoneId=3\r\n"
    data = {
        "name": "Zone.Identifier",
        "size": len(payload),
        "data": base64.b64encode(payload).decode(),
    }
    manifest = json.loads(off.stream_document(row, [data]))
    assert (
        manifest["file_id"] == row["cloud_id"] and manifest["file_sha256"] == row["sha"]
    )
    assert base64.b64decode(manifest["streams"][0]["data"]) == payload
    for invalid in ([data, data], [{**data, "name": "x:y"}], [{**data, "size": 1}]):
        with pytest.raises(off.SnapshotError):
            off.stream_document(row, invalid)


@pytest.mark.parametrize(("readonly","lost_ack"), [(False,False), (True,False), (False,True)])
def test_pinned_retirement_requires_cloud_and_durable_intent(
    tmp_path, monkeypatch, row, readonly, lost_ack
):
    monkeypatch.setattr(off, "state_root", lambda: tmp_path)
    monkeypatch.setattr(off, "check_source_owner", lambda *a: None)
    monkeypatch.setattr(off, "parent_folder", lambda *a: "private-parent")
    monkeypatch.setattr(materialized_cache, "process_references_many", lambda *a: [])
    monkeypatch.setattr(off, "children", lambda *a: {"a.bin": [binary(row)]})
    parsed = []
    replies = []
    with closing(off.database(tmp_path)) as db:
        with db:
            db.execute(
                "INSERT INTO files(path,parent,size,ticks,file_id,state,cloud_id,sha,version) VALUES(?,?,?,?,?,'uploaded',?,?,?)",
                (
                    row["path"],
                    "中文",
                    row["size"],
                    row["ticks"],
                    row["file_id"],
                    row["cloud_id"],
                    row["sha"],
                    row["version"],
                ),
            )

        @contextmanager
        def receiver(**options):
            assert options == {"personal_drive": True}
            yield object()

        def send(proc, msg):
            if msg.startswith(("commit ","commit-readonly ")):
                assert msg.startswith("commit-readonly " if readonly else "commit ")
                intent = db.execute("SELECT state,version,ntfs_read_only FROM files").fetchone()
                assert tuple(intent) == ("intent", "11" if readonly else "10",int(readonly))
                token = msg.split(" ")[1]
                replies.append({"state": "retired", "token": token, "allocated": 4096})
            elif msg.startswith("retain "):
                replies.append({"state": "retained", "token": msg.split(" ")[1]})
            elif (entry := json.loads(msg))["action"] == "check":
                parsed.append(entry)
                replies.append(
                    {
                        "state": "verified",
                        "token": entry["token"],
                        "allocated": 4096,
                        "streams": [],
                        "read_only": readonly,
                    }
                )

        monkeypatch.setattr(benchmark_duplicates, "native_owner", receiver)
        monkeypatch.setattr(benchmark_duplicates, "_send", send)
        def receive(*args,**kwargs):
            reply = replies.pop(0)
            if lost_ack and reply["state"]=="retired":
                raise benchmark_duplicates.NativeVerifierDisconnected("test EOF after commit")
            return reply
        monkeypatch.setattr(benchmark_duplicates, "_response", receive)
        class Drive:
            def bind(self): return {}
            def request(self, method, path, *, fields, body):
                assert readonly and method=="PATCH" and path=="files/"+row["cloud_id"]
                assert body=={"appProperties":{"stockagentNtfsReadOnly":"1"}}
                return binary(row,version="11",**body)
        drive = Drive()
        info = {"count": 1, "bytes": 7, "started": time.time()}
        assert off.retire_wave(db, drive, {}, info, "中文", apply=False) == 1
        assert off.summary(db)["uploaded"]["count"] == 1
        if lost_ack:
            with pytest.raises(benchmark_duplicates.NativeVerifierDisconnected):
                off.retire_wave(db, drive, {}, info, "中文", apply=True)
            assert off.summary(db)["intent"] == {"count":1,"bytes":7,"allocated":0}
            assert off.choose_wave(db,time.time())[0]["state"] == "intent"
            return
        assert off.retire_wave(db, drive, {}, info, "中文", apply=True) == 1
        assert off.summary(db)["retired"] == {"count": 1, "bytes": 7, "allocated": 4096}
        assert all(v["include_streams"] for v in parsed)
        assert off.choose_wave(db, time.time()) == []


def test_ready_journal_retries_and_fresh_files_alternate(tmp_path):
    with closing(off.database(tmp_path)) as db, db:
        db.executemany("INSERT INTO files(path,parent,size,state,reason,retry_at) VALUES(?,?,?,?,?,?)",[
            ('old/a','old',500,'intent','native_retirement_unconfirmed',100),
            ('new/b','new',400,'queued',None,0)])
        assert off.choose_wave(db,200)[0]['path']=='old/a'
        db.execute("INSERT INTO meta VALUES('last_work_lane','retry')")
        assert off.choose_wave(db,200)[0]['path']=='new/b'
        db.execute("UPDATE files SET state='retired' WHERE path='new/b'")
        assert off.choose_wave(db,200)[0]['path']=='old/a'


def test_readonly_property_cannot_validate_different_cloud_content(row):
    class Drive:
        def request(self,*a,**kw):
            return binary(row,appProperties={"stockagentNtfsReadOnly":"1"},sha256Checksum="d"*64)
    with pytest.raises(off.SnapshotError, match="cloud_generation_changed"):
        off.preserve_readonly(Drive(),binary(row),row,'private-parent')


def test_monitor_exports_only_aggregates(tmp_path):
    info = {"count": 3, "bytes": 100, "started": time.time() - 90}
    counts = {
        "uploaded": {"count": 1, "bytes": 10, "allocated": 0},
        "retired": {"count": 1, "bytes": 70, "allocated": 64},
        "held": {"count": 1, "bytes": 20, "allocated": 0},
    }
    off.observation(
        tmp_path,
        info,
        counts,
        "retiring",
        wave_bytes=80,
        wave_files=2,
        checked_bytes=70,
        checked_files=1,
    )
    path = tmp_path / "status.json"
    d = json.loads(path.read_bytes())
    d["private_file_name"] = "secret-example-name"
    path.write_text(json.dumps(d))
    overall, wave = storage_progress.personal_drive_tasks(tmp_path)
    assert overall["metrics"]["personal_copy_cloud_bytes"] == 80
    assert overall["metrics"]["personal_copy_released_bytes"] == 64
    assert overall["completed_bytes"] == 70 and wave["total_bytes"] == 80
    assert "secret-example-name" not in json.dumps([overall, wave])
    path.write_text(json.dumps({**d, "total_files": 4}))
    assert not storage_progress.personal_drive_tasks(tmp_path)


def test_large_upload_resumes_at_provider_acknowledged_offset(tmp_path, monkeypatch):
    from io import BytesIO
    from types import SimpleNamespace as Obj
    from stockagent.data_sync import personal_drive_resumable as uploader

    monkeypatch.setattr(uploader, "CHUNK", 4)
    row = {"size": 10, "path": "x/big.bin"}
    session = "https://www.googleapis.com/upload/drive/v3/files?upload_id=test-only"
    data = b"0123456789"
    requests_seen = []
    statuses = [
        Obj(status_code=308, headers={"Range": "bytes=0-3"}),
        Obj(status_code=503, headers={}),
        Obj(status_code=308, headers={"Range": "bytes=0-3"}),
        Obj(status_code=308, headers={"Range": "bytes=0-7"}),
        Obj(status_code=200, headers={}),
    ]

    class Provider:
        session = None

        def __init__(self):
            self.session = self

        def request(self, method, resource, **kwargs):
            if resource == "files/generateIds":
                return {"ids": ["large-file-id"]}
            if kwargs.get("missing_ok"):
                return None
            return {
                "id": "large-file-id",
                "parents": ["bound-parent"],
                "size": "10",
                "trashed": False,
            }

        def post(self, *a, **kw):
            return Obj(status_code=200, headers={"Location": session})

        def put(self, uri, **kw):
            assert uri == session
            requests_seen.append((kw["headers"]["Content-Range"], kw["data"]))
            return statuses.pop(0)

    with closing(off.database(tmp_path)) as db:
        with pytest.raises(off.SnapshotError):
            uploader.upload(
                db, Provider(), row, "bound-parent", BytesIO(data), lambda _: None
            )
        assert db.execute("select offset from large_uploads").fetchone()[0] == 4
        seen = []
        uploader.upload(db, Provider(), row, "bound-parent", BytesIO(data), seen.append)
        assert seen == [4, 8, 10] and tuple(
            db.execute("select offset,session from large_uploads").fetchone()
        ) == (10, None)
        assert requests_seen == [
            ("bytes 0-3/10", b"0123"),
            ("bytes 4-7/10", b"4567"),
            ("bytes */10", b""),
            ("bytes 4-7/10", b"4567"),
            ("bytes 8-9/10", b"89"),
        ]
    for uri in (
        "http://www.googleapis.com/upload/drive/v3/files?a=b",
        "https://other.example/upload/drive/v3/files?a=b",
        "https://www.googleapis.com@other.example/upload/drive/v3/files?a=b",
    ):
        with pytest.raises(off.SnapshotError):
            uploader.session_uri(uri)


def test_forecast_requires_measured_file_classes_and_keeps_byte_progress(tmp_path):
    from stockagent.data_sync import personal_drive_forecast as model

    mib = 1024**2
    with closing(off.database(tmp_path)) as db:
        with db:
            db.executemany(
                "INSERT INTO files(path,parent,size,state) VALUES(?,?,?,'queued')",
                [
                    ("a/tiny", "a", 100),
                    ("b/mid", "b", 2 * mib),
                    ("c/big", "c", 200 * mib),
                ],
            )
            db.executemany(
                "INSERT INTO dirs(path,confirmed) VALUES(?,?)",
                [("a", 1), ("b", 1), ("c", 1), ("empty", 0)],
            )
        model.initialize(db)
        started = time.time() - 320
        assert model.forecast(db, started)["pending_classes"] == 4
        for _ in range(2):
            model.record(db, "small", 10, 300, 20)
            model.record(db, "bulk", 1, 100 * mib, 10)
            model.record(db, "folder", 1, 0, 2)
        assert model.forecast(db, started)["remaining_seconds"] is None
        for _ in range(2):
            model.record(db, "medium", 1, 2 * mib, 3)
        f = model.forecast(db, started)
        assert f["remaining_seconds"] == [27, 27, 27]
        off.save(tmp_path / "forecast.json", f)
        info = {"count": 3, "bytes": 202 * mib + 100, "started": started}
        off.observation(tmp_path, info, off.summary(db), "uploading")
        r = storage_progress.personal_drive_tasks(tmp_path)[0]
        eta, _ = storage_progress.estimate(r, {}, now=f["observed_at_epoch"])
        assert eta["unit"] == "bytes" and eta["remaining_seconds"] == 27
        off.save(tmp_path / "forecast.json", {**f, "pending_retire_retries": 1, "stalled_retire_waves": 2})
        r = storage_progress.personal_drive_tasks(tmp_path)[0]
        eta, _ = storage_progress.estimate(r, {}, now=f["observed_at_epoch"])
        assert r["metrics"]["personal_copy_retire_retries"] == 1
        assert eta["state"] == "blocked" and eta["reason"] == "personal_copy_unconfirmed_retirement"
        assert eta["completion_at_utc"] is None
        off.save(tmp_path / "forecast.json", {**f, "pending_classes": 1})
        r = storage_progress.personal_drive_tasks(tmp_path)[0]
        eta, _ = storage_progress.estimate(r, {}, now=f["observed_at_epoch"])
        assert eta["state"] == "sampling" and eta["completion_at_utc"] is None


@pytest.mark.parametrize('status,reason,global_limit', [
    (403,'userRateLimitExceeded',True), (429,'',True),
    (403,'insufficientFilePermissions',False), (403,'myDriveHierarchyDepthLimitExceeded',False),
])
def test_resumable_transfer_separates_file_errors_from_shared_quota(status,reason,global_limit):
    from stockagent.data_sync.personal_drive_resumable import position
    from types import SimpleNamespace
    response = SimpleNamespace(status_code=status,json=lambda:{'error':{'errors':[{'reason':reason}]}})
    with pytest.raises(off.SnapshotError) as raised:
        position(response,100)
    assert isinstance(raised.value,off.spool.DriveDeferred) is global_limit


def test_last_folder_conflict_retries_without_hiding_or_blocking_siblings(tmp_path,monkeypatch):
    from stockagent.data_sync import personal_drive_forecast as timing
    with closing(off.database(tmp_path)) as db:
        with db:
            db.executemany("INSERT INTO dirs(path,confirmed) VALUES(?,0)", [('a',),('b',)])
        timing.initialize(db)
        def create(_db,_drive,_binding,path):
            if path == 'a':
                raise off.SnapshotError('cloud_name_conflict')
            with db:
                db.execute("UPDATE dirs SET confirmed=1 WHERE path=?",(path,))
        monkeypatch.setattr(off,'parent_folder',create)
        assert off.confirm_due_directory(db,None,None,empty_only=True) == 0
        assert off.confirm_due_directory(db,None,None) == 0
        assert off.confirm_due_directory(db,None,None) > time.time()
        assert db.execute("SELECT confirmed FROM dirs WHERE path='b'").fetchone()[0] == 1
        with db:
            db.execute("UPDATE dirs SET retry_at=0 WHERE path='a'")
        def quota(*args):
            raise off.spool.DriveDeferred('quota')
        monkeypatch.setattr(off,'parent_folder',quota)
        with pytest.raises(off.spool.DriveDeferred):
            off.confirm_due_directory(db,None,None)
        assert db.execute("SELECT confirmed FROM dirs WHERE path='a'").fetchone()[0] == 0


def test_only_clean_waves_share_the_native_process(monkeypatch):
    from types import SimpleNamespace
    opened, closed = [], []
    @contextmanager
    def native(*,personal_drive):
        assert personal_drive
        proc = SimpleNamespace(poll=lambda:None)
        opened.append(proc)
        try:
            yield proc
        finally:
            closed.append(proc)
    monkeypatch.setattr(benchmark_duplicates,'native_owner',native)
    with off.reuse_native_verifier() as borrow:
        assert not opened
        with borrow() as first:
            assert len(opened)==1
        with pytest.raises(off.SnapshotError), borrow() as second:
            assert second is first
            raise off.SnapshotError('interrupted before commit')
        assert closed==[first]
        with borrow() as third:
            assert third is not first
    assert len(opened)==len(closed)==2


@pytest.mark.parametrize('failure', ['wrong_token','unavailable','changed_root'])
def test_windows_source_is_rechecked_in_the_same_protocol_before_retirement(monkeypatch,failure):
    commands = []
    @contextmanager
    def session():
        yield object()
    monkeypatch.setattr(benchmark_duplicates,'_send',lambda _,data:commands.append(json.loads(data)))
    def reply(*args):
        return {'state':'source_check_failed' if failure=='unavailable' else 'source_checked',
                'token':'another' if failure=='wrong_token' else commands[-1]['token'],
                'root_id':'other' if failure=='changed_root' else 'original'}
    monkeypatch.setattr(benchmark_duplicates,'_response',reply)
    with pytest.raises(off.SnapshotError,match='native_source_check_unconfirmed|local_generation_changed'):
        off.check_source_owner({'id':'fixed-folder-id'},{'root_id':'original'},native_session=session)
    assert len(commands)==1 and commands[0]['action']=='source_check'


def test_individual_retry_does_not_preempt_other_work_then_resumes_from_offset(
    tmp_path,
):
    with closing(off.database(tmp_path)) as db:
        with db:
            db.executemany(
                "INSERT INTO files(path,parent,size,state,retry_at) VALUES(?,?,?,?,?)",
                [
                    ("big", ". ", 2**31, "retry", 100),
                    ("other", ".", 2**26, "queued", 0),
                ],
            )
            db.execute(
                "INSERT INTO large_uploads VALUES('big','id','private-session',1000)"
            )
        assert off.choose_wave(db, 99)[0]["path"] == "other"
        assert off.choose_wave(db, 100)[0]["path"] == "big"
