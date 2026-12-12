"""Measure complete upload/check/retire cycles for the fixed personal D inventory."""

import math
import statistics
import time
from pathlib import PurePosixPath


MIB = 1024**2
BANDS = {"small": (0, MIB), "medium": (MIB, 64 * MIB), "bulk": (64 * MIB, 2**63 - 1)}


def initialize(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS wave_samples (ended REAL PRIMARY KEY, band TEXT NOT NULL,
            items INTEGER NOT NULL, bytes INTEGER NOT NULL, seconds REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS empty_dirs (path TEXT PRIMARY KEY,retry_at REAL NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS wave_sample_band ON wave_samples(band,ended DESC);
    """)
    with db:
        db.execute(
            "INSERT OR IGNORE INTO meta VALUES('small_sibling_listing_epoch',?)",
            (str(time.time()),),
        )
    if db.execute("SELECT 1 FROM meta WHERE key='empty_dir_index'").fetchone():
        return
    populated = {r[0] for r in db.execute("SELECT DISTINCT parent FROM files")}
    populated.update(
        p
        for source in tuple(populated)
        for p in map(str, PurePosixPath(source).parents)
    )
    with db:
        db.executemany(
            "INSERT INTO empty_dirs(path) VALUES(?)",
            [
                (r[0],)
                for r in db.execute("SELECT path FROM dirs WHERE path!='.'")
                if r[0] not in populated
            ],
        )
        db.execute("INSERT INTO meta VALUES('empty_dir_index','1')")


def next_calibration(db):
    """Sample real pending files after the first large transfer frees D space."""
    if not db.execute(
        "SELECT 1 FROM large_uploads l JOIN files f USING(path) WHERE f.state='retired' LIMIT 1"
    ).fetchone():
        return []
    for band, (lo, hi) in BANDS.items():
        since = (
            float(
                db.execute(
                    "SELECT value FROM meta WHERE key='small_sibling_listing_epoch'"
                ).fetchone()[0]
            )
            if band == "small"
            else 0
        )
        samples = db.execute(
            "SELECT count(*) FROM (SELECT 1 FROM wave_samples WHERE band=? AND ended>=? LIMIT 2)",
            (band, since),
        ).fetchone()[0]
        if samples >= 2:
            continue
        # Dense and modest sibling batches expose different per-directory costs.
        target = 96 if samples == 0 else 16
        parent = db.execute(
            "SELECT parent,count(*) AS n FROM files WHERE state='queued' AND size>=? AND size<? "
            "GROUP BY parent ORDER BY abs(count(*)-?),parent LIMIT 1",
            (lo, hi, target),
        ).fetchone()
        if not parent:
            continue
        candidates = db.execute(
            "SELECT * FROM files WHERE parent=? AND state='queued' AND size>=? AND size<? "
            "ORDER BY size,path LIMIT ?",
            (parent[0], lo, hi, target),
        )
        rows, bytes_used = [], 0
        for row in candidates:
            if rows and bytes_used + row["size"] > 1024**3:
                break
            rows.append(dict(row))
            bytes_used += row["size"]
        if rows:
            return rows
    return []


def record(db, band, items, size, duration):
    if duration > 0 and items > 0:
        with db:
            db.execute(
                "INSERT INTO wave_samples VALUES(?,?,?,?,?)",
                (time.time(), band, items, size, duration),
            )


def record_files(db, rows, closed, duration):
    if not rows or closed != len(rows) or any(r["state"] != "queued" for r in rows):
        return
    placeholders = ",".join("?" for _ in rows)
    accepted = db.execute(
        "SELECT count(*) FROM files WHERE state='retired' AND path IN ("
        + placeholders
        + ")",
        tuple(r["path"] for r in rows),
    ).fetchone()[0]
    if accepted != len(rows):
        return
    for band, (lo, hi) in BANDS.items():
        if all(lo <= r["size"] < hi for r in rows):
            record(db, band, closed, sum(r["size"] for r in rows), duration)
            break


def forecast(db, started):
    estimates = [0.0, 0.0, 0.0]
    covered = 0
    lacking = []
    for band in (*BANDS, "folder"):
        if band == "folder":
            count = db.execute(
                "SELECT count(*) FROM empty_dirs e JOIN dirs d USING(path) WHERE d.confirmed=0"
            ).fetchone()[0]
            size = 0
        else:
            count, size = db.execute(
                "SELECT count(*),COALESCE(sum(size),0) FROM files WHERE state NOT IN ('retired','absent_after_intent') "
                "AND size>=? AND size<?",
                BANDS[band],
            ).fetchone()
        if not count:
            continue
        samples = db.execute(
            "SELECT items,bytes,seconds FROM wave_samples WHERE band=? ORDER BY ended DESC LIMIT 32",
            (band,),
        ).fetchall()
        if len(samples) < 2:
            lacking.append(band)
            continue
        # Small files and folders mostly pay per-entry costs. For the middle
        # band both costs occur within the same measured wall-clock cycle.
        projections = []
        for n, b, secs in samples:
            by_count = count * secs / n
            by_bytes = size * secs / b if b else 0
            projections.append(
                by_count
                if band in ("small", "folder")
                else by_bytes
                if band == "bulk"
                else max(by_count, by_bytes)
            )
        bounds = (min(projections), statistics.median(projections), max(projections))
        estimates = [a + b for a, b in zip(estimates, bounds)]
        covered += 1
    delayed = db.execute("SELECT count(*) FROM files WHERE state IN ('intent','uploaded') AND reason IS NOT NULL").fetchone()[0]
    pending_upload = db.execute("SELECT count(*) FROM files WHERE state='retry'").fetchone()[0]
    last_closed = db.execute("SELECT max(retired_at) FROM files WHERE state IN ('retired','absent_after_intent')").fetchone()[0]
    stalled = db.execute("SELECT value FROM meta WHERE key='stalled_retire_waves'").fetchone()
    return {
        "started_at_epoch": started,
        "observed_at_epoch": time.time(),
        "sampled_classes": covered,
        "pending_classes": len(lacking),
        "pending_retire_retries": delayed, "pending_upload_retries": pending_upload,
        "last_closed_epoch": int(last_closed) if last_closed is not None else None,
        "stalled_retire_waves": int(stalled[0]) if stalled else 0,
        "remaining_seconds": [max(1, math.ceil(s)) for s in estimates]
        if covered and not lacking
        else None,
    }
