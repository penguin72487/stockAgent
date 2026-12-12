"""Disposable local engineering index. Never consulted by execution or acceptance."""
from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import socket
import sqlite3
import stat
import tempfile
import time

from downloader.artifact_io import durable_replace
from scripts.agent_workflow import (
    SCHEMA_VERSION, Workflow, external_run_view, is_external_receipt, lock, now, run_view,
)

INDEX_NAME = "status-v1.sqlite3"
_SCHEMA = """
CREATE TABLE meta (payload TEXT NOT NULL);
CREATE TABLE tasks (entry TEXT PRIMARY KEY, fingerprint TEXT, task_id TEXT UNIQUE NOT NULL,
                    state TEXT NOT NULL, updated TEXT NOT NULL);
CREATE TABLE runs (entry TEXT PRIMARY KEY, fingerprint TEXT, run_id TEXT UNIQUE NOT NULL,
                   task_id TEXT NOT NULL, state TEXT NOT NULL, queued_at_utc TEXT NOT NULL,
                   exit_code INTEGER, dynamic INTEGER NOT NULL);
CREATE INDEX by_time ON runs(queued_at_utc,run_id);
CREATE INDEX by_task ON runs(task_id,queued_at_utc,run_id);
"""


def _identity(workflow: Workflow) -> dict:
    return {"version": 1, "receipt_schema": SCHEMA_VERSION,
            "host": socket.gethostname(), "root": str(workflow.root),
            "state_dir": str(workflow.state_dir)}


@contextmanager
def _reader(workflow: Workflow):
    path = workflow.state_dir / INDEX_NAME
    try:
        s = path.lstat()
        if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or s.st_mode & 0o077:
            raise ValueError("unsafe snapshot permissions")
        # A refresh never mutates the published file. A reader can finish on
        # the old inode even while a new generation is being installed.
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            row = db.execute("SELECT payload FROM meta").fetchone()
            if not row or not isinstance(meta := json.loads(row[0]), dict):
                raise ValueError("invalid index metadata")
            if meta.get("identity") != _identity(workflow):
                raise ValueError("incompatible snapshot")
            yield db, meta
    except (OSError, sqlite3.Error, KeyError, ValueError, TypeError) as exc:
        raise ValueError("status snapshot unavailable or incompatible; use index rebuild") from exc


def _files(root: Path) -> dict[tuple[str, str], str]:
    """Inspect each receipt. Replacing a file does not update its grandparent."""
    found = {}
    for folder, name in (("tasks", "task.json"), ("runs", "run.json")):
        if (root / folder).is_symlink():
            raise ValueError("linked receipt collection")
        try:
            entries = os.scandir(root / folder)
        except FileNotFoundError:
            continue
        with entries:
            for entry in entries:
                if entry.is_symlink():
                    raise ValueError("linked receipt directory")
                if not entry.is_dir(follow_symlinks=False):
                    continue
                try:
                    s = os.stat(os.path.join(entry.path, name), follow_symlinks=False)
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(s.st_mode):
                    raise ValueError("expected regular receipt")
                found[(folder, entry.name)] = (
                    f"{s.st_dev}/{s.st_ino}/{s.st_ctime_ns}/{s.st_mtime_ns}/{s.st_size}"
                )
    return found


def _project(workflow, key, fingerprint):
    folder, entry = key
    path = workflow.state_dir / folder / entry
    if folder == "tasks":
        task = workflow.read(path / "task.json")
        return entry, fingerprint, task["task_id"], task["state"], task["updated_at_utc"]
    path = path / "run.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    dynamic = False
    if is_external_receipt(data, workflow.root):
        record = external_run_view(path, data)
    else:
        data = workflow._require_local_receipt(path, data)
        # Queued age and running PID identity can change without any file write.
        dynamic = data["state"] in ("running", "queued")
        record = run_view(data, observe=dynamic)
    return (entry, fingerprint, record["run_id"], record["task_id"], record["state"],
            record["queued_at_utc"], record.get("exit_code"), int(dynamic))


def _populate(db, workflow, refresh, observed):
    files = _files(workflow.state_dir)
    cached = {}
    if refresh:
        with _reader(workflow) as (source, _):
            source.backup(db)
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("damaged snapshot; use index rebuild")
        for table in ("tasks", "runs"):
            for row in db.execute(f"SELECT * FROM {table}"):
                cached[(table, row[0])] = row
    else:
        db.executescript(_SCHEMA)

    changed = set(files) - set(cached)
    removed = cached.keys() - files.keys()
    for key, row in cached.items():
        if key in files and (row[1] != files[key] or (key[0] == "runs" and row[-1])):
            changed.add(key)
    for table, entry in removed | changed:
        db.execute(f"DELETE FROM {table} WHERE entry=?", (entry,))
    for key in sorted(changed):
        row = _project(workflow, key, files[key])
        placeholders = ",".join("?" for _ in row)
        db.execute(f"INSERT INTO {key[0]} VALUES ({placeholders})", row)
    if _files(workflow.state_dir) != files:
        raise ValueError("receipt inventory changed during build; retry the same index operation")
    total, foreign = db.execute(
        "SELECT count(*), count(*) FILTER (WHERE state='foreign_unverified') FROM runs"
    ).fetchone()
    meta = {
        "identity": _identity(workflow),
        "observed_at_utc": observed,
        "tasks": dict(db.execute("SELECT state,count(*) FROM tasks GROUP BY state")),
        "run_receipt_inventory": {
            "local_scope_count": total - foreign,
            "unverified_external_count": foreign,
            "boundary": "external outcomes are declared metadata, never local or live remote acceptance",
        },
        "read_receipts": len(changed), "reused_receipts": len(files) - len(changed),
        "removed_from_index": len(removed),
    }
    db.execute("DELETE FROM meta")
    db.execute("INSERT INTO meta VALUES (?)", (json.dumps(meta),))
    db.commit()
    if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
        raise ValueError("snapshot verification failed")
    return meta


def build_index(workflow: Workflow, *, refresh: bool) -> dict:
    """Publish a whole immutable database, or leave the last good one alone."""
    start = time.monotonic()
    root = workflow.state_dir
    if not root.is_dir():
        raise ValueError("state directory does not exist")
    target = root / INDEX_NAME
    with lock(root / ".status-index.lock"):
        fd, name = tempfile.mkstemp(prefix=".building-status-", dir=root)
        os.close(fd)
        candidate = Path(name)
        try:
            with closing(sqlite3.connect(candidate)) as db:
                db.execute("PRAGMA trusted_schema=OFF")
                db.execute("PRAGMA journal_mode=DELETE")
                meta = _populate(db, workflow, refresh, now())
            size = candidate.stat().st_size
            durable_replace(candidate, target)
        except (KeyError, TypeError, sqlite3.Error, OverflowError) as exc:
            raise ValueError("invalid receipt or index; previous snapshot retained") from exc
        finally:
            candidate.unlink(missing_ok=True)
    return {**meta, "snapshot_only": True, "index_bytes": size,
            "elapsed_s": round(time.monotonic() - start, 6)}


def brief(workflow: Workflow, *, task_id: str | None = None, limit: int = 10) -> dict:
    if not 1 <= limit <= 25:
        raise ValueError("limit must be 1..25")
    with _reader(workflow) as (db, meta):
        db.row_factory = sqlite3.Row
        sql = "SELECT run_id,task_id,state,queued_at_utc,exit_code FROM runs"
        args = []
        task = None
        if task_id is not None:
            sql += " WHERE task_id=?"
            args.append(task_id)
            row = db.execute("SELECT task_id,state,updated FROM tasks WHERE task_id=?",
                             (task_id,)).fetchone()
            task = dict(row) if row else None
        sql += " ORDER BY queued_at_utc DESC,run_id DESC LIMIT ?"
        runs = [dict(row) for row in db.execute(sql, (*args, limit))]
        age = datetime.now(UTC) - datetime.fromisoformat(meta["observed_at_utc"])
        return {
            "snapshot_only": True,
            "authority": "advisory only; refresh for changes, verify original receipts for actions",
            "observed_at_utc": meta["observed_at_utc"],
            "age_seconds": round(age.total_seconds(), 3),
            "host": meta["identity"]["host"],
            "task_id_filter": task_id, "selected_task": task,
            "tasks": meta["tasks"], "run_receipt_inventory": meta["run_receipt_inventory"],
            "runs": list(reversed(runs)),
        }
