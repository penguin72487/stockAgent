"""Durable, single-flight official responses collected while the TW working table is leased."""

from contextlib import contextmanager, closing
from datetime import datetime
import fcntl
import hashlib
from pathlib import Path
import sqlite3


class YuantaResponseSpool:
    def __init__(self, directory: Path):
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)
        self.db = directory / "prepared.sqlite3"
        with closing(self.connect()) as con:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("""CREATE TABLE IF NOT EXISTS responses (
                source_key TEXT PRIMARY KEY, observed TEXT NOT NULL, url TEXT NOT NULL,
                sha256 TEXT NOT NULL, positions INTEGER NOT NULL, body BLOB NOT NULL)""")

    def connect(self):
        return sqlite3.connect(self.db, timeout=15, isolation_level=None)

    @contextmanager
    def claim(self, key):
        stripe = hashlib.sha256(key.encode("ascii")).hexdigest()[:2]
        with (self.directory / f"slot-{stripe}.lock").open("a+b") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            yield

    def keys(self):
        with closing(self.connect()) as con:
            return dict(con.execute("SELECT source_key,sha256 FROM responses"))

    def count(self):
        with closing(self.connect()) as con:
            return con.execute("SELECT count(*) FROM responses").fetchone()[0]

    def load(self, key, url):
        with closing(self.connect()) as con:
            row = con.execute(
                "SELECT observed,url,sha256,positions,body FROM responses WHERE source_key=?",
                (key,),
            ).fetchone()
        if row is None:
            return None
        observed, stored_url, digest, count, body = row
        try:
            valid_time = datetime.fromisoformat(observed).tzinfo is not None
        except (TypeError, ValueError):
            valid_time = False
        if (
            stored_url != url
            or not valid_time
            or hashlib.sha256(body).hexdigest() != digest
        ):
            self.quarantine(key)
            return None
        return observed, digest, count, body

    def quarantine(self, key):
        # Called under the source key's lock. Keep the original failure evidence.
        with closing(self.connect()) as con, con:
            con.execute("BEGIN")
            con.execute(
                "CREATE TABLE IF NOT EXISTS rejected AS SELECT * FROM responses WHERE 0"
            )
            con.execute(
                "INSERT INTO rejected SELECT * FROM responses WHERE source_key=?",
                (key,),
            )
            con.execute("DELETE FROM responses WHERE source_key=?", (key,))

    def save(self, key, observed, url, digest, count, body):
        with closing(self.connect()) as con:
            con.execute(
                "INSERT INTO responses VALUES(?,?,?,?,?,?)",
                (key, observed, url, digest, count, body),
            )

    def acknowledge(self, confirmed):
        if confirmed:
            with closing(self.connect()) as con, con:
                con.execute("BEGIN")
                con.executemany(
                    "DELETE FROM responses WHERE source_key=? AND sha256=?", confirmed
                )
