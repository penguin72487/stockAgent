"""Extend a pinned cold archive with disjoint, receipt-bound lookup tables only."""

from collections import Counter
import json
from pathlib import PurePosixPath
import re

from tools import stockagent_cold_history as cold

CONTRACT = 'stockagent.history.cold-index.increment.v1'
_HASH = re.compile('[0-9a-f]{64}')


def fingerprint(batches):
    return cold.digest(cold.canonical({k: v['receipt'] for k, v in batches.items()}))


def _check(ok):
    if not ok:
        raise ValueError('unbound cold index increment')


def extend(index, previous, increment):
    """Validate the entire link before changing the in-memory view. Never write the parent."""
    _check(index['contract'] == cold.CONTRACT and increment['contract'] == CONTRACT
           and increment['parent'] == previous and _HASH.fullmatch(previous)
           and increment['parent_stage'] == index['seed'] and increment['seed'] != index['seed']
           and _HASH.fullmatch(increment['seed'])
           and increment['scope'] == index['scope'] and increment['atlas_scope'] == index['atlas_scope']
           and fingerprint(index['batches']) == increment['parent_receipts'])
    batches, rows = increment['batches'], increment['rows']
    _check(batches and rows and not index['batches'].keys() & batches.keys()
           and not index['rows'].keys() & rows.keys())
    seen = Counter()
    for key, entry in batches.items():
        _check(cold.BATCH.fullmatch(key) and all(_HASH.fullmatch(entry[k]) for k in
                                              ('receipt', 'pack_sha256', 'index_sha256'))
               and len(entry['signature']) == 5 and all(type(i) is int for i in entry['signature'])
               and 0 < entry['signature'][2] <= 384 << 20)
    for number, entry in rows.items():
        batch = entry['batch']
        _check(re.fullmatch(r'0|[1-9][0-9]{0,3}', number) and int(number) < 9014
               and batch in batches and entry['market'] == batch.split('-')[0]
               and type(entry['grain']) is int and entry['grain'] in (1024, 65536)
               and type(entry['primary']) is int and 0 <= entry['primary'] < 9014
               and all(_HASH.fullmatch(entry[k]) for k in
                       ('atlas', 'cohort', 'primary_generation', 'primary_control_sha256')))
        for label in ('folder', 'primary_folder'):
            p = PurePosixPath(entry[label])
            _check(not p.is_absolute() and '..' not in p.parts and len(p.parts) >= 4
                   and p.parents[2].as_posix() in ('1m/_hot_tail', '1m', 'daily')
                   and p.parent.parent.name == '_working_incremental_v1'
                   and re.fullmatch('[0-9a-f]{24}', p.parent.name)
                   and p.name.endswith('.parquet.manifest.json.parts'))
        seen[batch] += 1
    updated = {**index['batches'], **batches}
    counts = increment['counts']
    _check(seen == increment['tables_by_batch'] and seen.keys() == batches.keys()
           and counts['tables'] == len(rows) and counts['files'] >= counts['tables']
           and counts['files'] == counts['alone'] + counts['local'] + counts['requires_primary']
           and all(type(n) is int and n >= 0 for n in counts.values())
           and counts['pack_bytes'] == sum(v['signature'][2] for v in batches.values())
           and len(updated) == increment['passed_batches']
           and len(index['rows'])+len(rows) == increment['passed_tables']
           and fingerprint(updated) == increment['receipts'])
    totals = Counter(index['counts'])
    totals.update(counts)
    return {**index, 'batches': updated, 'rows': {**index['rows'], **rows},
            'counts': dict(totals), 'seed': increment['seed']}


def open_archive(catalog, expected, pack_root, atlas_root, selected_roots=None, *, increments=()):
    """Open the base directory and an ordered sequence of (increment path, expected SHA-256)."""
    reader = cold.Archive(catalog, expected, pack_root, atlas_root, selected_roots)
    reader.index_sha256 = expected
    for path, key in increments:
        raw = cold.fixed(path, key, 16 << 20)
        doc = json.loads(cold.inflate(raw, 64 << 20), object_pairs_hook=cold.history._unique)
        reader.index = extend(reader.index, reader.index_sha256, doc)
        reader.index_sha256 = key
        reader.catalog_bytes += len(raw)
    return reader
