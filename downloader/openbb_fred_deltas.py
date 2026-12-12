"""Plan append-only FRED observations through OpenBB's existing owner."""
from __future__ import annotations

from collections import Counter
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

try:
    from downloader.artifact_io import atomic_write_json, sha256_file
except ModuleNotFoundError:  # The enrolled launcher runs downloader/ directly.
    from artifact_io import atomic_write_json, sha256_file

ENDPOINT = 'economy.fred_series'
SEARCH = 'economy.fred_search'
AFTER = '_stockagent_fred_updated_after'
THROUGH = '_stockagent_fred_observe_through'
FRONTIERS = 'fred_observation_frontiers.parquet'
CURSOR = 'fred_release_incremental_v1'


def _published_wave(root, connection, *, plan_token=None, through=None):
    """Bind the assigned raw files to the queryable version before moving the date cursor."""
    import duckdb
    from scripts.openbb_l1_fred_long import CONTRACT, _hash, _sources, receipt_directory

    segments, files, rows = connection.execute(
        "SELECT COUNT(*),COALESCE(SUM(source_files),0),COALESCE(SUM(output_rows),0) "
        "FROM l1_compaction_segments WHERE endpoint=? AND status='success'", (ENDPOINT,)).fetchone()
    receipt = receipt_directory(root) / 'current.json'
    catalog = root / 'openbb_l1.duckdb'
    if not segments or not receipt.is_file() or not catalog.is_file():
        return None
    if through is not None and connection.execute(
            "SELECT 1 FROM tasks AS t WHERE t.active=1 AND t.plan_token=? AND t.endpoint=? "
            "AND t.status='success' AND json_extract(t.kwargs_json,'$.end_date')=? AND NOT EXISTS ("
            "SELECT 1 FROM l1_compaction_members AS m JOIN l1_compaction_segments AS s ON s.segment_id=m.segment_id "
            "WHERE m.task_id=t.task_id AND m.endpoint=t.endpoint AND s.endpoint=t.endpoint AND s.status='success' "
            "AND m.source_rows=t.rows AND m.task_updated_at=t.updated_at) LIMIT 1",
            (plan_token,ENDPOINT,through)).fetchone():
        return None
    raw = receipt.read_bytes()
    layout = json.loads(raw)
    if (layout.get('contract') != CONTRACT or layout.get('endpoint') != ENDPOINT
            or (layout.get('source_segments'),layout.get('rows')) != (segments,rows)):
        return None
    source_revision = _hash([segment.revision for segment in _sources(connection)])
    if layout.get('source_revision_sha256') != source_revision:
        return None
    before = catalog.stat()
    try:
        with duckdb.connect(str(catalog), read_only=True) as db:
            published = db.execute('SELECT query_state,segment_count,source_files,rows,view_input_signature '
                                   'FROM l1_catalog WHERE endpoint=?', [ENDPOINT]).fetchone()
            if not layout.get('view_signature') or published != ('published',segments,files,rows,layout['view_signature']):
                return None
            sampled_rows, first, last = db.execute('SELECT COUNT(*),MIN(observation_date),MAX(observation_date) '
                                                   'FROM openbb_l1_economy_fred_series').fetchone()
    except duckdb.Error as error:
        raise ValueError('FRED published query catalog could not be verified') from error
    if (sampled_rows, str(first), str(last)) != (rows, layout.get('first_date'), layout.get('last_date')):
        return None
    digest = sha256_file(catalog)
    after = catalog.stat()
    if (not os.path.samestat(before,after) or (before.st_size,before.st_mtime_ns,before.st_ctime_ns)
            != (after.st_size,after.st_mtime_ns,after.st_ctime_ns) or receipt.read_bytes() != raw):
        return None
    return dict(verified_at_utc=datetime.now(UTC).isoformat(),source_files=files,source_segments=segments,
                query_rows=rows,source_revision_sha256=source_revision,
                view_signature=layout['view_signature'],database_sha256=digest,
                normalization_sha256=hashlib.sha256(raw).hexdigest())


def prepare_frontiers(root: Path) -> None:
    """Derive a small series/date index from the accepted, pinned query view."""
    import duckdb
    from scripts.openbb_l1_fred_long import CONTRACT, receipt_directory

    pin = receipt_directory(root) / 'current.json'
    catalog = root / 'openbb_l1.duckdb'
    raw = pin.read_bytes()
    plan = json.loads(raw)
    if plan.get('contract') != CONTRACT or plan.get('endpoint') != ENDPOINT:
        raise ValueError('FRED normalization receipt does not bind the current endpoint')
    state = root / '_state'
    index, proof = state / FRONTIERS, state / 'fred_observation_frontiers.json'
    signature = plan['view_signature']
    if proof.is_file() and index.is_file():
        recorded = json.loads(proof.read_bytes())
        if recorded['view_signature'] == signature and sha256_file(index) == recorded['index_sha256']:
            return
    with tempfile.TemporaryDirectory(dir=state, prefix='fred-frontiers-') as scratch:
        result = Path(scratch) / FRONTIERS
        with duckdb.connect(str(catalog), read_only=True, config={'threads': 4}) as db:
            selected = db.execute('SELECT view_name, query_state, view_input_signature, rows '
                                  'FROM l1_catalog WHERE endpoint=?', [ENDPOINT]).fetchone()
            if selected != ('openbb_l1_economy_fred_series', 'published', signature, plan['rows']):
                raise ValueError('FRED long-table normalization is waiting for canonical query publication')
            db.execute('COPY (SELECT series_id, MAX(observation_date) AS last_date '
                       'FROM openbb_l1_economy_fred_series GROUP BY series_id) TO ? (FORMAT PARQUET)',
                       [str(result)])
        if pin.read_bytes() != raw:
            raise ValueError('FRED active long-table source advanced during the index read')
        index_hash = sha256_file(result)
        os.replace(result, index)
        atomic_write_json(proof, {'view_signature': signature, 'index_sha256': index_hash})


@lru_cache(maxsize=1)
def _read_frontiers(path: Path, digest: str) -> dict[str, date]:
    import pyarrow.parquet as pq

    if sha256_file(path) != digest:
        raise ValueError('FRED last-observed date index differs from its query receipt')
    table = pq.read_table(path, columns=['series_id', 'last_date'])
    values = dict(zip(table['series_id'].to_pylist(), table['last_date'].to_pylist(), strict=True))
    if len(values) != len(table) or any(not name or last is None for name, last in values.items()):
        raise ValueError('FRED last-observed dates have ambiguous series membership')
    if sha256_file(path) != digest:
        raise ValueError('FRED last-observed date index changed during the read')
    return values


def source_date(value) -> date | None:
    if value is None or value == '':
        return None
    return date.fromisoformat(str(value)[:10])


def observation_windows(root: Path, records, *, after: date, through: date, floor: date):
    proof = json.loads((root / '_state/fred_observation_frontiers.json').read_bytes())
    frontiers = _read_frontiers(root / '_state' / FRONTIERS, proof['index_sha256'])
    for row in records:
        series = str(row.get('series_id') or row.get('symbol') or row.get('id') or '')
        if not re.fullmatch(r'[a-zA-Z0-9_.-]{1,128}', series):
            raise ValueError('FRED release catalog contains an unsupported series identifier')
        updated = source_date(row.get('last_updated'))
        if updated is not None and updated < after:
            continue
        last = frontiers.get(series)
        first = last + timedelta(days=1) if last is not None else max(floor, source_date(row.get('observation_start')) or floor)
        available = source_date(row.get('observation_end'))
        if first <= through and (available is None or first <= available):
            yield series, {'symbol': series, 'start_date': first.isoformat(),
                           'end_date': through.isoformat(), 'limit': 100000}


def release_work(manifest, context, token, *, end, cursors, make_task):
    """Reuse the original release roster and one outstanding wave per release."""
    wave = cursors.setdefault(CURSOR, {})
    active_end = max(wave.values(), default=end)
    pages = Counter()
    rows = manifest.connection.execute(
        "SELECT scope_key,status FROM tasks WHERE plan_token=? AND endpoint=? AND active=1 "
        "AND scope_key LIKE 'release=%'", (token, SEARCH))
    releases, pending = set(), set()
    for scope, status in rows:
        anchor, _, suffix = scope.partition('/')
        release = anchor.removeprefix('release=')
        if release.isdecimal():
            releases.add(release)
            if suffix.startswith('incremental=') and status not in {'success', 'empty'}:
                pending.add(release)
            if suffix.partition('/')[0] == f'incremental={active_end}':
                pages[status] += 1
    # While the previous observation tail is still being acquired or is
    # unassigned in L1, today's older readback would recreate that same tail.
    backlog = bool(wave and manifest.connection.execute(
        "SELECT 1 FROM tasks WHERE plan_token=? AND endpoint=? AND active=1 "
        "AND status IN ('pending','running','retry','deferred') LIMIT 1", (token, ENDPOINT)).fetchone())
    if wave and not backlog and manifest.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='l1_unassigned_success_v1'").fetchone():
        backlog = bool(manifest.connection.execute(
            'SELECT 1 FROM l1_unassigned_success_v1 WHERE plan_token=? AND endpoint=? LIMIT 1',
            (token, ENDPOINT)).fetchone())
    eligible = [] if backlog else sorted((release for release in releases - pending
                                           if wave.get(release, context.end_date) < end), key=int)
    query_proof = None
    if (eligible and wave and not pending and manifest.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='l1_compaction_segments'").fetchone()):
        query_proof = _published_wave(context.output_dir, manifest.connection, plan_token=token, through=active_end)
        if query_proof is None:
            eligible = []
            backlog = True
    # Only catalog pages derive windows from the query index. Observation
    # requests already have fixed start/end dates. Leave their established
    # frontier alone while the raw collector and the L1 writer advance.
    if eligible or pending:
        prepare_frontiers(context.output_dir)
    tasks = []
    for release in eligible:
        after = wave.get(release, context.end_date)
        tasks.append(make_task(context, SEARCH, f'release={release}/incremental={end}', {
            'query': '', 'release_id': int(release), 'search_type': 'release',
            'order_by': 'last_updated', 'sort_order': 'desc', 'limit': 1000,
            AFTER: after, THROUGH: end,
        }, ('fred',)))
        wave[release] = end
    observations = {status: {'tasks': count, 'rows': observations}
        for status, count, observations in manifest.connection.execute(
            "SELECT status,COUNT(*),COALESCE(SUM(rows),0) FROM tasks "
            "WHERE active=1 AND plan_token=? AND endpoint=? "
            "AND json_extract(kwargs_json,'$.end_date')=? GROUP BY status", (token, ENDPOINT, active_end))}
    return tasks, {'endpoint': ENDPOINT, 'mode': CURSOR, 'release_catalogs': len(releases),
                   **({'completed_wave_query_readback':query_proof} if query_proof and pages and observations
                       and pages.keys() <= {'success','empty'} and observations.keys() <= {'success','empty'} else {}),
                   'prior_catalogs_pending': len(pending), 'catalogs_enqueued': len(tasks),
                   'waiting_for_previous_observations': backlog, 'checked_through': active_end,
                   'catalog_page_status': dict(pages), 'observation_status': observations}
