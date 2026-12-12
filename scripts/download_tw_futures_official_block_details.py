#!/usr/bin/env python3
"""Retain dated TAIFEX block detail responses for exact-print reconciliation."""
from __future__ import annotations

import argparse
import csv
from datetime import UTC, date, datetime
import io
import json
from pathlib import Path
import sys

import requests

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_bytes, atomic_write_json, sha256_file
from stockagent.data.tw_futures_official_block_details import ENDPOINTS, response_status


def volume_inventory(start: date, end: date, output: Path, *, base: Path | None = None,
                     session=None) -> dict:
    """Append a bounded official total-volume interval without changing originals."""
    from scripts.check_acquisition_capacity import priority_dispatch_status
    from stockagent.data.tw_index_futures import _parse_trading_date
    if not start <= end or (end-start).days > 365 or output.exists() or output.is_symlink():
        raise ValueError('new output and one interval of at most 366 dates required')
    output = output.resolve()
    if not output.is_relative_to(ROOT/'data_tw_index_futures'):
        raise ValueError('block source output must remain in data_tw_index_futures')
    sources, pins = [], {}
    if base is not None:
        base = base.resolve(strict=True)
        pins[str(base)] = sha256_file(base)
        previous = json.loads(base.read_bytes())
        if previous.get('source') != 'taifex_official_block_volume_inventory_v1':
            raise ValueError('original ranged block inventory required')
        intervals = []
        for source in previous['sources']:
            a, b = (date.fromisoformat(source[k]) for k in ('source_first_date', 'source_last_date'))
            if (not a <= b or (b-a).days > 365 or a <= end and start <= b
                    or any(a <= d and c <= b for c, d in intervals)
                    or source.get('url') != 'https://www.taifex.com.tw/cht/3/dlProductOrderDown'
                    or source.get('method') != 'POST' or source.get('http_status') != 200
                    or source.get('form', {}).get('queryStartDate') != a.strftime('%Y/%m/%d')
                    or source.get('form', {}).get('queryEndDate') != b.strftime('%Y/%m/%d')):
                raise ValueError('block inventory intervals overlap or differ')
            path = Path(source['path']).resolve(strict=True)
            if sha256_file(path) != source['sha256']:
                raise ValueError('original block source changed')
            pins[str(path)] = source['sha256']
            intervals.append((a, b))
            sources.append({**source, 'path': str(path)})
    ancestor = output.parent
    while not ancestor.exists():
        ancestor = ancestor.parent
    capacity = priority_dispatch_status(ancestor, additional_headroom_bytes=16*1024**2)
    if capacity.get('state') not in {'admitted', 'not_enrolled'}:
        raise RuntimeError('block source capacity not admitted')
    url = 'https://www.taifex.com.tw/cht/3/dlProductOrderDown'
    form = dict(queryType='', goDay='', dateaddcnt='', queryStartDate=start.strftime('%Y/%m/%d'),
                queryEndDate=end.strftime('%Y/%m/%d'))
    owned = session is None
    session = session or requests.Session()
    try:
        with session.post(url, data=form, timeout=(10, 90), stream=True) as response:
            body = bytearray()
            for chunk in response.iter_content(1024*1024):
                body.extend(chunk)
                if len(body) > 16*1024**2:
                    raise ValueError('block volume response exceeds bounded interval budget')
            status, response_url = response.status_code, response.url
    finally:
        if owned:
            session.close()
    output.mkdir(parents=True, exist_ok=False)
    raw = output/f'block_{start}_{end}.raw'
    atomic_write_bytes(raw, bytes(body))
    source = dict(observed_at_utc=datetime.now(UTC).isoformat(), url=url, response_url=response_url,
        method='POST', form=form, http_status=status, path=str(raw), sha256=sha256_file(raw), bytes=len(body),
        source_first_date=str(start), source_last_date=str(end))
    # Preserve failed HTTP/schema evidence, but never publish a valid inventory.
    atomic_write_json(output/'response.json', source)
    reader = csv.DictReader(io.StringIO(bytes(body).decode('cp950'))) if status == 200 else None
    required = {'交易日期', '契約', '到期月份(週別)', '成交數量', '交易時段'}
    if reader is None or not required <= set(reader.fieldnames or []):
        raise ValueError('official block HTTP response or CSV schema is invalid')
    rows = list(reader)
    for row in rows:
        if (not start <= _parse_trading_date(row['交易日期']) <= end
                or not row['契約'].strip() or not row['到期月份(週別)'].strip()
                or int(row['成交數量']) < 0 or row['交易時段'].strip() not in {'一般', '盤後'}):
            raise ValueError('official block date, quantity or session differs')
    if any(sha256_file(Path(p)) != h for p, h in pins.items()):
        raise ValueError('original block inventory changed during acquisition')
    source.update(schema_valid=True, source_rows=len(rows),
                  day_session_rows=sum(row['交易時段'].strip() == '一般' for row in rows))
    result = dict(source='taifex_official_block_volume_inventory_v1', sources=[*sources, source],
        observed_at_utc=datetime.now(UTC).isoformat(), source_pins=pins, schema_verified=True,
        scope='read-only research audit; not a training release', capacity=capacity)
    atomic_write_json(output/'manifest.json', result)
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--date', action='append')
    p.add_argument('--volume-start', type=date.fromisoformat)
    p.add_argument('--volume-end', type=date.fromisoformat)
    p.add_argument('--base-volume-inventory', type=Path)
    p.add_argument('--output', required=True, type=Path)
    args = p.parse_args()
    if args.volume_start is not None or args.volume_end is not None or args.base_volume_inventory is not None:
        if args.date or args.volume_start is None or args.volume_end is None:
            p.error('volume inventory requires --volume-start and --volume-end, without --date')
        result = volume_inventory(args.volume_start, args.volume_end, args.output, base=args.base_volume_inventory)
        print(json.dumps({'manifest': str(args.output/'manifest.json'),
                          'new_source_rows': result['sources'][-1]['source_rows']}))
        return 0
    if not args.date:
        p.error('exact --date selections or a volume inventory interval required')
    out = args.output.resolve()
    manifest = out/'manifest.json'
    if manifest.exists():
        raise FileExistsError('official detail manifest already exists')
    days = sorted({date.fromisoformat(day) for day in args.date})
    records = []
    with requests.Session() as session:
        for day in days:
            text_day = day.strftime('%Y/%m/%d')
            form = dict(queryType='', goDay='', dateaddcnt='', queryStartDate=text_day,
                        queryEndDate=text_day)
            for kind, (endpoint, _) in ENDPOINTS.items():
                folder = out/str(day)
                folder.mkdir(parents=True, exist_ok=True)
                member = folder/(kind+'.raw')
                if member.exists():
                    raise FileExistsError(f'preserve existing official detail response: {member}')
                url = 'https://www.taifex.com.tw/cht/3/'+endpoint
                response = session.post(url, data=form, timeout=40)
                atomic_write_bytes(member, response.content)
                try:
                    status = response_status(response.content, kind) if response.status_code == 200 else 'rejected_http'
                except (UnicodeError, ValueError):
                    status = 'rejected_encoding'
                records.append(dict(date=str(day), kind=kind, url=url, method='POST', form=form,
                    http_status=response.status_code, status=status, path=str(member.relative_to(out)),
                    bytes=member.stat().st_size, sha256=sha256_file(member),
                    observed_at_utc=datetime.now(UTC).isoformat()))
                print(json.dumps({k:v for k,v in records[-1].items() if k not in ('form',)}, ensure_ascii=False), flush=True)
    atomic_write_json(manifest, dict(contract='taifex_official_block_detail_inventory_v1',
        observed_at_utc=datetime.now(UTC).isoformat(), requested_dates=[str(d) for d in days],
        sources=records))
    return int(any(r['status'] not in ('complete', 'official_explicit_empty') for r in records))


if __name__ == '__main__':
    raise SystemExit(main())
