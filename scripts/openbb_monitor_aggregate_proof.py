"""Reuse exact OpenBB status queries within a journal-bound task generation."""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat

from downloader.artifact_io import atomic_write_bytes
from scripts import openbb_l1_source_journal as journal
from scripts.openbb_l1_task_counts import TaskCountProofUnavailable, _source_contract


MAX_PROOF_BYTES = 16 * 1024**2
POLICY = 'openbb-monitor-query-results-v1'
SERVICE_CACHE = Path(__file__).resolve().parents[1]/'service_data/cache/openbb-monitor'


def query_cache_path(database):
    """Keep disposable observer writes outside every archived source tree."""
    source_key = hashlib.sha256(os.fsencode(Path(database).resolve())).hexdigest()
    return SERVICE_CACHE/(source_key+'.json')


def _json(value):
    return json.dumps(value, separators=(',', ':'), allow_nan=False, ensure_ascii=False)


def _sha(body):
    return hashlib.sha256(body.encode()).hexdigest()


def _marker(connection):
    if not connection.in_transaction:
        raise ValueError('OpenBB monitor requires a pinned source snapshot')
    hook = connection.execute("SELECT sql FROM main.sqlite_schema WHERE type='trigger' AND name=?",
                              (journal.MONITOR_TRIGGER,)).fetchone()
    if hook is None or journal._canonical_sql(hook[0]) != journal._canonical_sql(journal.MONITOR_SQL):
        raise ValueError('full monitor mutation hook unavailable')
    marker, contract, _key_index = _source_contract(connection)
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    if not boot:
        raise ValueError('missing local boot identity')
    return [boot, marker, contract]


def _read(path):
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        with os.fdopen(descriptor, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_mode & 0o077 or info.st_size > MAX_PROOF_BYTES):
                return None
            envelope = json.loads(stream.read(MAX_PROOF_BYTES + 1))
        body = envelope['body']
        if isinstance(body, str) and envelope['sha256'] == _sha(body):
            proof = json.loads(body)
            if isinstance(proof, dict):
                return proof
    except (OSError, ValueError, TypeError, KeyError):
        return None
    return None


def _quiescent(rows):
    # Running/eligible/deferred buckets change with wall time. An aggregate
    # without any pending, running or recent accepted tasks ages monotonically
    # to the same values, even if provider budgets or cooldowns continue to move.
    return all(row['status'] not in ('pending', 'running') and row['recent_tasks'] == 0 for row in rows)


class MonitorQueryResults:
    def __init__(self, connection, path, observed, *, database_identity, reuse, legacy_path=None):
        self.connection = connection
        self.path = path
        self.observed = observed
        self.marker = None
        self.previous = {}
        self.results = {}
        if not reuse:
            return
        try:
            marker = _marker(connection)
        except (OSError, ValueError, sqlite3.Error, TaskCountProofUnavailable):
            return
        if tuple(marker[1][:2]) != database_identity:
            return
        self.marker = marker
        proof = _read(path)
        if proof is None and legacy_path is not None:
            proof = _read(legacy_path)
        if (proof and proof.get('policy') == POLICY and proof.get('marker') == self.marker
                and isinstance(proof.get('results'), dict)):
            try:
                if datetime.fromisoformat(proof['observed']) <= observed:
                    self.previous = proof['results']
            except (KeyError, TypeError, ValueError):
                pass

    def fetchall(self, query, parameters, *, timeless_scope=None):
        # Time-independent SQL binds its exact parameters. The aggregate can
        # bind its logical scope only when its result proves invariance in time.
        if self.marker is None:
            return self.connection.execute(query, parameters).fetchall()
        key = _sha(_json([query, parameters if timeless_scope is None else timeless_scope,
                          timeless_scope is not None]))
        previous = self.previous.get(key)
        if isinstance(previous, list) and all(isinstance(row, dict) for row in previous):
            self.results[key] = previous
            return previous
        rows = self.connection.execute(query, parameters).fetchall()
        if timeless_scope is None or _quiescent(rows):
            self.results[key] = [dict(row) for row in rows]
        return rows

    def publish(self):
        if not self.results or self.results == self.previous and self.path.is_file():
            return
        try:
            body = _json(dict(policy=POLICY, marker=self.marker, observed=self.observed.isoformat(),
                              results=self.results))
        except (TypeError, ValueError):
            # SQLite can hold older values that the JSON receipt cannot encode.
            return
        data = _json(dict(body=body, sha256=_sha(body))).encode() + b'\n'
        if len(data) <= MAX_PROOF_BYTES:
            try:
                atomic_write_bytes(self.path, data, mode=0o600, durable=True)
            except OSError:
                # An unavailable performance receipt leaves the authoritative
                # SQL result valid and the next run free to build it again.
                pass
