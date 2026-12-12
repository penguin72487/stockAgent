"""Account for the encoded bytes required by fixed archive manifests.

The input is the original layout observer's validated metadata. No payload,
filesystem traversal, or inference about safe deletion is needed here.
"""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
import os
from pathlib import Path
import re
import sqlite3
import stat
from zoneinfo import ZoneInfo


CONTRACT = 'stockagent.encoded_archive_footprint.v1'
TAIPEI = ZoneInfo('Asia/Taipei')
_PUBLISHED = re.compile(r'-(\d{8}T\d{6})\d{9}Z-l\d+-')
METRICS = ('manifest_count', 'namespace_count', 'current_versions', 'current_file_references',
           'current_logical_reference_bytes', 'current_encoded_bytes', 'retained_encoded_bytes',
           'history_only_encoded_bytes', 'all_version_reference_bytes', 'shared_reference_bytes',
           'current_unique_objects', 'retained_unique_objects', 'largest_object_bytes',
           'undated_encoded_bytes')

DAILY_METRICS = ('shioaji_last_modified_file_bytes', 'finmind_complement_current_task_bytes',
                 'finmind_sponsor_current_task_bytes','finlab_quota_window_peak_sample_bytes',
                 'C_WSL_net_volume_bytes','E_ext4_net_volume_bytes','D_net_volume_bytes',
                 'observed_daily_merge_encoded_bytes')


def public_daily_activity(value, *, now):
    if not isinstance(value, dict) or value.get('contract') != 'stockagent.source_storage_activity.v1':
        return None
    try:
        timestamp = datetime.fromisoformat(value['observed_at_utc'])
        if (timestamp.tzinfo is None or timestamp.timestamp() > now+120
                or timestamp.astimezone(TAIPEI).date().isoformat() != value.get('as_of_day')):
            return None
    except (TypeError, ValueError, KeyError):
        return None
    rows = {}
    metrics = value.get('metrics')
    if not isinstance(metrics, dict):
        return None
    for key in DAILY_METRICS:
        row = metrics.get(key)
        if not isinstance(row, dict):
            continue
        keys = ('mean_bytes','peak_bytes','calendar_days','days_with_records')
        if not all(type(row.get(k)) is int and abs(row[k]) < 2**53 for k in keys):
            continue
        if (not 1 <= row['days_with_records'] <= row['calendar_days'] <= 30
                or (not key.endswith('_net_volume_bytes') and min(row['mean_bytes'], row['peak_bytes']) < 0)):
            continue
        rows[key] = {k:row[k] for k in keys}
    return {'as_of_day':value['as_of_day'], 'stale':now-timestamp.timestamp()>36*3600, 'metrics':rows}


def publication_time(snapshot_id):
    # Native packed snapshots bind the HLC physical UTC clock in their ID.
    # Imported IDs without the exact shape have no attributable local date.
    match = _PUBLISHED.search(snapshot_id)
    if match:
        try:
            return datetime.strptime(match[1], '%Y%m%dT%H%M%S').replace(tzinfo=UTC)
        except ValueError:
            pass
    return None


def publication_day(snapshot_id):
    stamp = publication_time(snapshot_id)
    return stamp.astimezone(TAIPEI).date() if stamp else None


def previous_complete_model(current, candidate):
    """Keep an independently dated complete census when today's owner is busy."""
    if not isinstance(current, dict) or not current.get('incomplete_datasets') or not isinstance(candidate, dict):
        return None
    try:
        before = datetime.fromisoformat(candidate['observed_at_utc'])
        latest = datetime.fromisoformat(current['observed_at_utc'])
        if before.tzinfo is None or latest.tzinfo is None or before > latest:
            return None
    except (KeyError, ValueError, TypeError):
        return None
    if candidate.get('incomplete_datasets') == 0 and public_footprint(
            candidate, observed_at=candidate['observed_at_utc'], incomplete=0) is not None:
        return candidate
    return None


class EncodedFootprint:
    def __init__(self):
        self.content = {}
        self.heads = set()
        self.first = {}
        self.namespaces = {}
        self.counts = Counter()
        self.published_deltas = {}
        self._old_owners = {}
        self._head_pack_references = {}

    def observe_namespace(self, rows):
        if not rows:
            return
        identity = rows[0]['authority'], rows[0]['dataset']
        if identity in self.namespaces:
            raise ValueError('archive namespace observed twice')
        current, retained = set(), set()
        logical = files = 0
        for row in rows:
            if (row['authority'], row['dataset']) != identity:
                raise ValueError('mixed archive namespace')
            self.counts['manifest_count'] += 1
            if row['current']:
                self.counts['current_versions'] += 1
                logical += row['logical_bytes']
                files += row['files']
            day = publication_day(row['snapshot_id'])
            delta = row.get('daily_source_delta')
            if day is not None and delta is not None:
                sizes = ('changed_file_logical_bytes','installed_encoded_bytes')
                if not all(type(delta.get(k)) is int and delta[k] >= 0 for k in sizes):
                    raise ValueError('invalid published source delta')
                totals = self.published_deltas.setdefault(day.isoformat(), Counter())
                totals.update({k:delta[k] for k in sizes})
                totals['publications'] += 1
            for item in (*row['objects'], row['inventory']):
                digest, size = item['sha256'], item['bytes']
                if self.content.setdefault(digest, size) != size:
                    raise ValueError('encoded content length conflict')
                self.counts['all_version_reference_bytes'] += size
                retained.add(digest)
                if row['current']:
                    current.add(digest)
                    if item.get('kind') == 'pack':
                        # A descriptor's live bytes/count refer to this manifest.
                        # Summing across heads conservatively double-counts any
                        # shared members; never call this physical reclamation.
                        live = self._head_pack_references.setdefault(digest, [0, 0, identity])
                        live[0] += item.get('logical_bytes', size)
                        live[1] += item.get('file_count', 1)
                        if live[2] != identity:
                            live[2] = None
                else:
                    owner, kind = self._old_owners.setdefault(digest, (
                        identity, 'inventory' if item is row['inventory'] else item.get('kind','other')))
                    if owner != identity and owner is not None:
                        self._old_owners[digest] = (None, kind)
                if day is not None and (digest not in self.first or day < self.first[digest]):
                    self.first[digest] = day
        self.heads.update(current)
        self.counts['current_logical_reference_bytes'] += logical
        self.counts['current_file_references'] += files
        self.namespaces[identity] = {
            'current_logical_reference_bytes': logical, 'current_file_references': files,
            'current_encoded_bytes': sum(self.content[key] for key in current),
            'retained_encoded_bytes': sum(self.content[key] for key in retained)}

    def history_attribution(self):
        """Disjoint historical addresses, including an explicit cross-namespace pool."""
        result = {}
        for digest, (owner, kind) in self._old_owners.items():
            if digest not in self.heads:
                result.setdefault(owner, Counter())[kind] += self.content[digest]
        return result

    def sparse_current_packs(self):
        from stockagent.data_sync.packed_snapshots import sparse_pack_reference
        for digest,(logical,files,owner) in self._head_pack_references.items():
            item = {'kind':'pack', 'bytes':self.content[digest], 'logical_bytes':logical, 'file_count':files}
            if sparse_pack_reference(item):
                authority, dataset = owner or ('shared','multiple namespaces')
                yield {'authority':authority, 'dataset':dataset, 'sha256':digest, 'encoded_bytes':item['bytes'],
                       'referenced_logical_bytes':logical, 'file_references':files}

    def summary(self, *, observed_at, incomplete):
        retained = sum(self.content.values())
        current = sum(self.content[key] for key in self.heads)
        daily = Counter()
        for digest, day in self.first.items():
            daily[day] += self.content[digest]
        sparse = [item['encoded_bytes'] for item in self.sparse_current_packs()]
        return {'contract': CONTRACT, 'observed_at_utc': observed_at, 'incomplete_datasets': incomplete,
            'head_large_packs_with_tiny_members': len(sparse),
            'head_large_packs_with_tiny_members_bytes': sum(sparse),
            **{k: self.counts[k] for k in ('manifest_count', 'current_versions', 'current_file_references',
                'current_logical_reference_bytes', 'all_version_reference_bytes')},
            'namespace_count': len(self.namespaces), 'current_encoded_bytes': current,
            'retained_encoded_bytes': retained, 'history_only_encoded_bytes': retained-current,
            'shared_reference_bytes': self.counts['all_version_reference_bytes']-retained,
            'current_unique_objects': len(self.heads), 'retained_unique_objects': len(self.content),
            'largest_object_bytes': max(self.content.values(), default=0),
            'undated_encoded_bytes': retained-sum(daily.values()),
            'observed_incremental_publications_by_day': {k:dict(v) for k,v in sorted(self.published_deltas.items())},
            'first_retained_reference_by_day': {day.isoformat(): value for day, value in sorted(daily.items())}}


def public_footprint(value, *, observed_at, incomplete):
    """Whitelist aggregate numbers and bind them to this census, including partials."""
    if (not isinstance(value, dict) or value.get('contract') != CONTRACT
            or value.get('observed_at_utc') != observed_at or value.get('incomplete_datasets') != incomplete
            or type(incomplete) is not int or incomplete < 0):
        return None
    def bounded(n):
        return type(n) is int and 0 <= n < 2**53
    if not all(bounded(value.get(k)) for k in METRICS):
        return None
    head, retained, references = (value[k] for k in
        ('current_encoded_bytes', 'retained_encoded_bytes', 'all_version_reference_bytes'))
    if (retained-head != value['history_only_encoded_bytes']
            or references-retained != value['shared_reference_bytes']):
        return None
    history = value.get('first_retained_reference_by_day')
    if not isinstance(history, dict) or len(history) > 40000:
        return None
    try:
        cutoff = datetime.fromisoformat(observed_at).astimezone(TAIPEI).date()
        if any(date.fromisoformat(key).isoformat() != key or not bounded(n) for key, n in history.items()):
            return None
    except (ValueError, TypeError):
        return None
    if sum(history.values()) + value['undated_encoded_bytes'] != retained:
        return None
    days = [history.get((cutoff-timedelta(days=i)).isoformat(), 0) for i in range(1, 8)]
    result = {**{k: value[k] for k in METRICS}, 'contract': CONTRACT, 'observed_at_utc': observed_at,
            'incomplete_datasets': incomplete,
            'last_seven_full_days_first_reference_bytes': sum(days),
            'last_seven_full_days_peak_first_reference_bytes': max(days)}
    observed = value.get('observed_incremental_publications_by_day')
    if isinstance(observed, dict):
        counters = ('changed_file_logical_bytes','installed_encoded_bytes','publications')
        totals = Counter()
        for i in range(1, 8):
            row = observed.get((cutoff-timedelta(days=i)).isoformat())
            if isinstance(row, dict) and all(bounded(row.get(k)) for k in counters):
                totals.update({k: row[k] for k in counters})
        if totals['publications'] and all(bounded(totals[k]) for k in counters):
            result['last_seven_full_days_observed_incremental'] = dict(totals)
    change = value.get('since_last_complete_census')
    if incomplete == 0 and isinstance(change, dict):
        try:
            start = datetime.fromisoformat(change['from_utc'])
            end = datetime.fromisoformat(observed_at)
            added, net = change['first_observed_bytes'], change['net_retained_bytes']
            if (start.tzinfo is not None and start < end and bounded(added)
                    and type(net) is int and abs(net) < 2**53):
                result['since_last_complete_census'] = dict(from_utc=start.isoformat(),
                    first_observed_bytes=added, net_retained_bytes=net)
        except (ValueError, KeyError, TypeError):
            pass
    if incomplete:
        prior = previous_complete_model(value, value.get('previous_complete'))
        if prior is not None:
            result['previous_complete'] = public_footprint(prior, observed_at=prior['observed_at_utc'], incomplete=0)
    return result


def record_complete_census(path: Path, footprint: EncodedFootprint, summary):
    """One transaction per complete census. Moving, retiring or re-observing a SHA adds zero."""
    if summary['incomplete_datasets']:
        return None
    stamp = datetime.fromisoformat(summary['observed_at_utc'])
    if stamp.tzinfo is None:
        raise ValueError('census time needs an offset')
    stamp = stamp.astimezone(UTC).isoformat()
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError('footprint accounting needs a private regular file')
    finally:
        os.close(fd)
    with closing(sqlite3.connect(path, timeout=1)) as db, db:
        db.execute('BEGIN IMMEDIATE')
        db.execute('CREATE TABLE IF NOT EXISTS seen (sha BLOB PRIMARY KEY, bytes INTEGER NOT NULL) WITHOUT ROWID')
        db.execute('CREATE TABLE IF NOT EXISTS samples (stamp TEXT PRIMARY KEY, retained INTEGER NOT NULL, '
                   'start TEXT, added INTEGER, net INTEGER) WITHOUT ROWID')
        recent = db.execute('SELECT stamp,retained,start,added,net FROM samples ORDER BY stamp DESC LIMIT 1').fetchone()
        if recent is not None and stamp <= recent[0]:
            if stamp == recent[0] and recent[2] is not None:
                return dict(from_utc=recent[2], first_observed_bytes=recent[3], net_retained_bytes=recent[4])
            return None
        # Only newly inserted addresses contribute to this interval. Keep the
        # seen set across retirements so reappearance is not intake.
        db.execute('CREATE TEMP TABLE incoming (sha BLOB PRIMARY KEY, bytes INTEGER NOT NULL) WITHOUT ROWID')
        db.executemany('INSERT INTO incoming VALUES (?,?)', ((bytes.fromhex(k), n) for k,n in footprint.content.items()))
        if db.execute('SELECT 1 FROM incoming i JOIN seen s USING(sha) WHERE i.bytes!=s.bytes LIMIT 1').fetchone():
            raise ValueError('historical encoded content length conflict')
        added = db.execute('SELECT coalesce(sum(i.bytes),0) FROM incoming i LEFT JOIN seen s USING(sha) '
                           'WHERE s.sha IS NULL').fetchone()[0]
        db.execute('INSERT OR IGNORE INTO seen SELECT * FROM incoming')
        retained = summary['retained_encoded_bytes']
        start = recent[0] if recent else None
        net = retained-recent[1] if recent else None
        db.execute('INSERT INTO samples VALUES (?,?,?,?,?)', (stamp, retained, start, added if recent else None, net))
        return dict(from_utc=start, first_observed_bytes=added, net_retained_bytes=net) if recent else None
