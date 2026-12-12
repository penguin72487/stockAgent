"""Official EIA price workbooks inside the existing OpenBB worker/HTTP quota.

The WPSR host rejects the old price-workbook routes. DNAV publishes the same
named price series and their units; record its distinct source identity. One
workbook serves many query windows without downloading it again in this run.
"""
from __future__ import annotations

from datetime import date
from io import BytesIO
import hashlib
import re
import threading
import time
import zipfile
from urllib import request as urlrequest
from urllib.error import HTTPError, URLError

import pyarrow as pa

CONTRACT = 'official_eia_dnav_prices_v1'
LEGACY_CONTRACT = 'official_eia_wpsr_legacy_zip_v1'
LEGACY_URL = 'https://ir.eia.gov/wpsr/wpsr_legacy.zip'
LEGACY_MEMBERS = {
    'balance_sheet':'psw01.xls', 'inputs_and_production':'psw02.xls',
    'refiner_blender_net_production':'psw03.xls', 'crude_petroleum_stocks':'psw04.xls',
    'gasoline_fuel_stocks':'psw05.xls', 'total_gasoline_by_sub_padd':'psw05a.xls',
    'distillate_fuel_oil_stocks':'psw06.xls', 'imports':'psw07.xls',
    'imports_by_country':'psw08.xls', 'weekly_estimates':'psw09.xls',
}
SPOT = 'https://www.eia.gov/dnav/pet/xls/PET_PRI_SPT_S1_D.xls'
RETAIL = 'https://www.eia.gov/dnav/pet/xls/PET_PRI_GND_DCUS_NUS_{}.xls'
TABLES = {
    'spot_prices_crude_gas_heating': {'crude': 1, 'conventional_gas': 2, 'rbob': 3, 'heating_oil': 4},
    'spot_prices_diesel_jet_fuel_propane': {'diesel': 5, 'jet_fuel': 6, 'propane': 7},
    'retail_prices': {'weekly': 1, 'monthly': 1},
}
_BOOKS = {}
_LOCK = threading.Lock()
_SERIES = {}
_SERIES_LOCK = threading.Lock()
_LEGACY_LOCK = threading.Lock()
_LEGACY_ARCHIVE = None


class EiaWorkbookTransientError(RuntimeError):
    """A public workbook transport failure, never a missing-series result."""
    def __init__(self, code=None):
        self.code = code
        super().__init__('temporary EIA public workbook HTTP ' + str(code))


def _download(url, opener):
    request = urlrequest.Request(url, headers={'User-Agent': 'stockAgent-economic-research/1.0'})
    try:
        with (opener or urlrequest.urlopen)(request, timeout=60) as response:
            body = response.read(32 * 1024**2 + 1)
    except HTTPError as error:
        if error.code in {403,408,429,500,502,503,504}:
            raise EiaWorkbookTransientError(error.code) from error
        raise
    except (URLError,TimeoutError,ConnectionError) as error:
        raise EiaWorkbookTransientError() from error
    return body


def legacy_workbook(category, *, opener=None):
    """Read the named history workbook from EIA's shared weekly release."""
    import pandas as pd
    global _LEGACY_ARCHIVE
    member = LEGACY_MEMBERS[category]
    with _LEGACY_LOCK:
        cached = _LEGACY_ARCHIVE if opener is None else None
        if cached is None or time.monotonic()-cached[0] >= 300:
            body = _download(LEGACY_URL, opener)
            if len(body) > 32*1024**2 or not zipfile.is_zipfile(BytesIO(body)):
                raise ValueError('invalid EIA weekly release ZIP')
            cached = time.monotonic(), body, hashlib.sha256(body).hexdigest()
            if opener is None:
                _LEGACY_ARCHIVE = cached
    _, body, digest = cached
    with zipfile.ZipFile(BytesIO(body)) as archive:
        entries = [entry for entry in archive.infolist() if entry.filename == member]
        if len(entries) != 1 or not 0 < entries[0].file_size <= 32*1024**2:
            raise ValueError('missing, duplicate or oversized EIA weekly workbook')
        raw = archive.read(entries[0])
    if not raw.startswith(bytes.fromhex('d0cf11e0a1b11ae1')):
        raise ValueError('invalid EIA historical workbook format')
    return pd.ExcelFile(BytesIO(raw)), {
        '_source_contract':LEGACY_CONTRACT, '_source_url':LEGACY_URL, '_source_member':member,
        '_source_archive_sha256':digest, '_source_sha256':hashlib.sha256(raw).hexdigest(),
    }


def _workbook(url, *, opener=None):
    import pandas as pd
    with _LOCK:
        if opener is None and url in _BOOKS and time.monotonic()-_BOOKS[url][0] < 300:
            return _BOOKS[url][1]
        body = _download(url, opener)
        if len(body) > 32 * 1024**2 or not body.startswith((b'PK\x03\x04', bytes.fromhex('d0cf11e0a1b11ae1'))):
            raise ValueError('EIA response is not a bounded Excel workbook')
        book = pd.ExcelFile(BytesIO(body))
        value = book, hashlib.sha256(body).hexdigest()
        if opener is None:
            _BOOKS[url] = time.monotonic(), value
        return value


def fetch_prices(kwargs: dict, *, opener=None) -> pa.Table:
    import pandas as pd
    from openbb_core.provider.utils.errors import EmptyDataError
    category = kwargs['category']
    mapping = TABLES[category]
    requested = str(kwargs.get('table') or 'all').split(',')
    selected = list(mapping) if requested == ['all'] else requested
    if not selected or any(name not in mapping for name in selected):
        raise ValueError('Unknown EIA price table; no partial category accepted')
    start = date.fromisoformat(str(kwargs.get('start_date') or '1900-01-01')[:10])
    end = date.fromisoformat(str(kwargs.get('end_date') or date.today())[:10])
    records = []
    for table in selected:
        frequency = 'daily' if category != 'retail_prices' else table
        url = SPOT if frequency == 'daily' else RETAIL.format('W' if table == 'weekly' else 'M')
        book, digest = _workbook(url, opener=opener)
        sheet = 'Data ' + str(mapping[table])
        with _SERIES_LOCK:
            # Only three bounded workbooks; retain one parsed revision per
            # table, avoiding XML/XLS decoding for every historical window.
            key = (url, sheet, table)
            cached = _SERIES.get(key) if opener is None else None
            if cached and cached[0] == digest:
                records.extend(row for row in cached[1] if start <= row['date'] <= end)
                continue
        header = pd.read_excel(book, sheet_name=sheet, header=None, nrows=3)
        if header.iloc[1, 0] != 'Sourcekey' or header.iloc[2, 0] != 'Date':
            raise ValueError('EIA price series header changed')
        symbols = header.iloc[1, 1:].tolist()
        titles = header.iloc[2, 1:].tolist()
        if len(set(symbols)) != len(symbols) or any(not isinstance(x, str) or not x for x in symbols):
            raise ValueError('EIA duplicate or invalid source series keys')
        frame = pd.read_excel(book, sheet_name=sheet, header=None, skiprows=3)
        parsed, identities = [], set()
        for values in frame.itertuples(index=False, name=None):
            if pd.isna(values[0]):
                continue
            observed = pd.Timestamp(values[0]).date()
            for order, (symbol, title, value) in enumerate(zip(symbols, titles, values[1:]), 1):
                if pd.isna(value):
                    continue
                unit = re.fullmatch(r'(.*?)\s*\(([^()]*)\)\s*', title)
                if unit is None or not isinstance(value, (float, int)):
                    raise ValueError('EIA price value/unit schema changed')
                identity = (frequency, observed, symbol)
                if identity in identities:
                    raise ValueError('EIA duplicate source observation')
                identities.add(identity)
                parsed.append({'date': observed, 'table': table, 'symbol': symbol, 'order': order,
                    'title': unit[1].strip(), 'value': float(value), 'unit': unit[2],
                    'frequency': frequency, '_source_url': url, '_source_sha256': digest,
                    '_source_contract': CONTRACT})
        if opener is None:
            with _SERIES_LOCK:
                _SERIES[key] = digest, parsed
        records.extend(row for row in parsed if start <= row['date'] <= end)
    if not records:
        raise EmptyDataError('Validated EIA official price workbooks contain no observations in this window')
    return pa.Table.from_pylist(records)
