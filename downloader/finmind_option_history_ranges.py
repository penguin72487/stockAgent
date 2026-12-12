"""Resume a timed-out exact option history through disjoint official date queries."""
from __future__ import annotations

from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from downloader.artifact_io import atomic_write_json, durable_replace, sha256_file
from downloader.finmind_errors import SourceError
from downloader.finmind_option_stream import OPTION_RANGE_ERRORS, StreamedOptionRows, _admit, fetch
from downloader.finmind_updates import ResponseRows

FIRST_DATE = date(2001, 12, 1)  # FinMind TaiwanOptionDaily's published history floor.
DAY = timedelta(days=1)
DOCUMENTATION = 'https://finmind.github.io/en/tutor/TaiwanMarket/Derivative/#options-daily-trading-information-taiwanoptiondaily'


def _folder(root: Path, task) -> Path:
    return root / '.option-history-windows' / hashlib.sha256(task.data_id.encode()).hexdigest()


def planned(root: Path, task) -> bool:
    return (_folder(root, task) / 'plan.json').is_file()


def _halve(start: date, end: date) -> list[dict]:
    middle = start + (end - start) // 2
    return [{'start': a.isoformat(), 'end': b.isoformat()}
            for a, b in ((start, middle), (middle + DAY, end))]


def _load_plan(folder: Path, task, today: date, *, initialize=True) -> tuple[Path, dict]:
    path = folder / 'plan.json'
    if today <= FIRST_DATE or path.is_symlink():
        raise ValueError('option_window_plan_namespace_or_date_invalid')
    if initialize and not path.exists():
        plan = {'version': 1, 'dataset': task.dataset, 'data_id': task.data_id, 'end': today.isoformat(),
                'windows': _halve(FIRST_DATE, today)}
        atomic_write_json(path, plan, durable=True)
    else:
        plan = json.loads(path.read_bytes())
    if plan.get('version') != 1 or (plan.get('dataset'), plan.get('data_id')) != (task.dataset, task.data_id):
        raise ValueError('option_window_plan_identity_changed')
    next_day = FIRST_DATE
    for window in plan['windows']:
        lo, hi = (date.fromisoformat(window[key]) for key in ('start', 'end'))
        if lo != next_day or not lo <= hi <= today:
            raise ValueError('option_window_plan_has_gap_or_overlap')
        next_day = hi + DAY
    if (next_day - DAY).isoformat() != plan['end']:
        raise ValueError('option_window_plan_end_changed')
    return path, plan


def split_truncated_window(root: Path, task, *, today: date, failed_at: str) -> bool:
    """Reuse a verified plan and split its first unfinished range without another API call."""
    folder = _folder(root, task)
    if not planned(root, task):
        return False
    if folder.resolve() != folder.absolute():
        raise ValueError('option_window_plan_namespace_or_date_invalid')
    path, plan = _load_plan(folder, task, today, initialize=False)
    prior = plan.get('truncated_window_repair') or {}
    if prior.get('failed_at_utc') == failed_at:
        return True  # The plan update may have committed ahead of the queue transaction.
    for index, window in enumerate(plan['windows']):
        if 'rows' in window:
            continue
        start, end = (date.fromisoformat(window[key]) for key in ('start', 'end'))
        if start == end:
            return False
        plan['windows'][index:index+1] = _halve(start, end)
        plan['truncated_window_repair'] = {'failed_at_utc': failed_at, 'start': window['start'], 'end': window['end']}
        atomic_write_json(path, plan, durable=True)
        return True
    return False


def _save_window(folder: Path, window: dict, value) -> None:
    if isinstance(value, StreamedOptionRows):
        final = folder / f'{value.sha256}.parquet'
        if final.exists():
            if sha256_file(final) != value.sha256:
                raise ValueError('option_window_checkpoint_changed')
            value.path.unlink()
        else:
            durable_replace(value.path, final)
        window.update(rows=value.rows, sha256=value.sha256, row_sum=value.row_sum,
                      first_date=value.source_date, last_date=value.last_source_date, observation=value.observation)
    else:
        window.update(rows=0, observation=value.observation)


def _combine(folder: Path, windows: list[dict], sampler, minimum_free: int):
    nonempty = [item for item in windows if item['rows'] > 0]
    observed = max((item['observation'] for item in windows), key=lambda item: item['response_received_at_utc'])
    if not nonempty:
        return ResponseRows([], observation=observed)
    members = []
    for item in nonempty:
        digest = item['sha256']
        if not re.fullmatch('[a-f0-9]{64}', digest):
            raise ValueError('option_window_checkpoint_identity_changed')
        path = folder / f'{digest}.parquet'
        if path.is_symlink() or sha256_file(path) != digest:
            raise ValueError('option_window_checkpoint_changed')
        member = pq.ParquetFile(path)
        if member.metadata.num_rows != item['rows']:
            raise ValueError('option_window_checkpoint_rows_changed')
        members.append(member)
    schema = pa.unify_schemas([member.schema_arrow for member in members], promote_options='permissive')
    fd, name = tempfile.mkstemp(prefix='assembled-', suffix='.parquet', dir=folder)
    os.close(fd)
    output = Path(name)
    null_counts = dict.fromkeys(schema.names, 0)
    total_rows = sum(item['rows'] for item in nonempty)
    try:
        with pq.ParquetWriter(output, schema, compression='zstd', use_compliant_nested_type=False) as writer:
            for member in members:
                for batch in member.iter_batches(batch_size=8192, use_threads=False):
                    _admit(folder, sampler, minimum_free)
                    fields = dict(zip(batch.schema.names, batch.columns, strict=True))
                    arrays = [fields[f.name].cast(f.type, safe=True) if f.name in fields
                              else pa.nulls(batch.num_rows, type=f.type) for f in schema]
                    for field, values in zip(schema, arrays, strict=True):
                        null_counts[field.name] += values.null_count
                    writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))
        if pq.ParquetFile(output).metadata.num_rows != total_rows:
            raise ValueError('option_window_assembly_rows_changed')
        row_sum = sum(item['row_sum'] for item in nonempty) % (1 << 256)
        return StreamedOptionRows(output, total_rows, sha256_file(output),
                                  hashlib.sha256(f'{total_rows}:{row_sum:064x}'.encode()).hexdigest(),
                                  {name: total_rows-count for name, count in null_counts.items()},
                                  {**observed, 'response_rows': total_rows},
                                  min(item['first_date'] for item in nonempty),
                                  max(item['last_date'] for item in nonempty), row_sum)
    except BaseException:
        output.unlink(missing_ok=True)
        raise
    finally:
        for member in members:
            member.close()


def advance(session, limiter, root, task, token, *, today, capacity_sampler=None):
    """At most one API call per dispatch. None means the parent remains incomplete."""
    from downloader.download_finmind_complement import MIN_FREE_BYTES

    if (task.dataset, task.kind, task.partition) != ('TaiwanOptionDaily', 'id_history', 'history') or not task.data_id:
        raise ValueError('option_window_parent_identity_changed')
    folder = _folder(root, task)
    folder.mkdir(parents=True, exist_ok=True)
    if folder.resolve() != folder.absolute():
        raise ValueError('option_window_plan_namespace_or_date_invalid')
    path, plan = _load_plan(folder, task, today)
    windows = plan['windows']
    pending = next(((i, item) for i, item in enumerate(windows) if 'rows' not in item), None)
    # Assemble only on a later dispatch. A capacity wait during assembly must
    # never repeat the last successful HTTP call or lose its completed window.
    if pending is not None:
        index, item = pending
        lo, hi = (date.fromisoformat(item[key]) for key in ('start', 'end'))
        try:
            value, _ = fetch(session, limiter, root, task, token, today=today,
                             capacity_sampler=capacity_sampler, window=(lo, hi))
        except SourceError as error:
            if error.code not in OPTION_RANGE_ERRORS or lo == hi:
                raise
            windows[index:index+1] = _halve(lo, hi)
        else:
            _save_window(folder, item, value)
        atomic_write_json(path, plan, durable=True)
        return None, {'request_calls_this_turn': 1, 'verified_windows': sum('rows' in w for w in windows),
                      'planned_windows': len(windows), 'rows': sum(w.get('rows', 0) for w in windows)}
    return _combine(folder, windows, capacity_sampler, MIN_FREE_BYTES), {
        'request_calls_this_turn': 0, 'request_count': len(windows),
        'query_shape': 'per_id_verified_inclusive_date_windows', 'request_start_date': FIRST_DATE.isoformat(),
        'request_end_date': plan['end'], 'data_id': task.data_id, 'documentation_url': DOCUMENTATION,
        'verified_windows': [{k: w[k] for k in ('start', 'end', 'rows', 'observation')} for w in windows],
    }
