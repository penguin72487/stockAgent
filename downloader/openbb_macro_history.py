"""Bounded Arrow readers for two OpenBB economic series.

Requests use the archive worker's urllib boundary limiter. This module never
writes the manifest, publishes a file or advances a migration checkpoint.
"""
from __future__ import annotations

import csv
from datetime import date
from decimal import Decimal, InvalidOperation
import io
import json
import math
import re
from urllib import request
from urllib.parse import urlencode

import pyarrow as pa


OECD_FLOW = "DSD_NAMAIN1@DF_QNA_EXPENDITURE_USD"
CHOKEPOINT_LAYER = ("https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
                    "Daily_Chokepoints_Data/FeatureServer/0/query")
MAX_RESPONSE_BYTES = 16 * 1024**2


def _window(kwargs):
    start, end = (date.fromisoformat(str(kwargs[key])) for key in ("start_date", "end_date"))
    if start > end:
        raise ValueError("reversed archive query")
    return start, end


def _fetch(url, accept, opener):
    query = request.Request(url, headers={"User-Agent": "stockAgent-economic-research/1.0",
                                          "Accept": accept})
    with (opener or request.urlopen)(query, timeout=60) as response:
        content = response.read(MAX_RESPONSE_BYTES + 1)
    if len(content) > MAX_RESPONSE_BYTES:
        raise ValueError("economic response exceeds single-page limit")
    return content.decode("utf-8-sig")


def nominal_quarterly_usd(kwargs, *, opener=None):
    """Read the same national-accounts flow and level units as the existing archive."""
    from openbb_oecd.models.gdp_nominal import CODE_TO_COUNTRY_GDP

    if tuple(kwargs.get(k) for k in ("country", "frequency", "units", "price_base")) != (
            "all", "quarter", "level", "current_prices"):
        raise ValueError("unsupported nominal GDP dimensions")
    start, end = _window(kwargs)
    url = (f"https://sdmx.oecd.org/public/rest/data/OECD.SDD.NAD,{OECD_FLOW},1.1/"
           "Q...S1..B1GQ.....V..?" + urlencode({
               "startPeriod": str(start), "endPeriod": str(end), "dimensionAtObservation": "AllDimensions",
               "detail": "full", "format": "csvfile"}))
    text = _fetch(url, "application/vnd.sdmx.data+csv;version=2.0", opener)
    expected = {"STRUCTURE_ID": f"OECD.SDD.NAD:{OECD_FLOW}(1.1)", "FREQ": "Q", "SECTOR": "S1", "ADJUSTMENT": "Y",
                "TRANSACTION": "B1GQ", "PRICE_BASE": "V", "UNIT_MEASURE": "USD_PPP", "UNIT_MULT": "6"}
    reader = csv.DictReader(io.StringIO(text))
    fields = reader.fieldnames or []
    if len(fields) != len(set(fields)) or not (set(expected) | {"REF_AREA", "TIME_PERIOD", "OBS_VALUE"}) <= set(fields):
        raise ValueError("OECD nominal GDP schema mismatch")
    rows, seen = [], set()
    for row in reader:
        if (None in row or None in row.values() or not row["REF_AREA"]
                or any(row[key] != value for key, value in expected.items())):
            raise ValueError("OECD nominal GDP dimensions changed")
        match = re.fullmatch(r"(\d{4})-Q([1-4])", row["TIME_PERIOD"])
        if not match:
            raise ValueError("invalid quarterly observation")
        day = date(int(match[1]), 1 + (int(match[2]) - 1) * 3, 1)
        if not start <= day <= end:
            continue
        country = CODE_TO_COUNTRY_GDP.get(row["REF_AREA"], row["REF_AREA"]).replace("_", " ").title()
        country = country.replace("Oecd", "OECD")
        if (day, country) in seen:
            raise ValueError("duplicate GDP country and quarter")
        seen.add((day, country))
        try:
            level = Decimal(row["OBS_VALUE"]) * 1_000_000
        except InvalidOperation as exc:
            raise ValueError("invalid nominal GDP observation") from exc
        if not level.is_finite() or not -(2**63) <= level < 2**63:
            raise ValueError("invalid nominal GDP level")
        rows.append({"date": day.isoformat(), "country": country, "value": int(level)})
    if not rows:
        raise ValueError("OECD nominal GDP has no validated observations")
    rows.sort(key=lambda row: (row["date"], -row["value"]))
    return pa.Table.from_pylist(rows).replace_schema_metadata({
        b"source": expected["STRUCTURE_ID"].encode(), b"unit": b"USD_PPP", b"historical_point_in_time": b"false"})


def chokepoint_volume(kwargs, *, opener=None):
    """Fetch all ports in date order, including IDs added since the SDK's static list."""
    if kwargs.get("chokepoint"):
        raise ValueError("bounded all-chokepoint reader cannot widen a filtered query")
    start, end = _window(kwargs)
    where = f"date >= TIMESTAMP '{start} 00:00:00' AND date <= TIMESTAMP '{end} 00:00:00'"

    def page(**options):
        params = {"where": where, "f": "json", **options}
        body = json.loads(_fetch(CHOKEPOINT_LAYER + "?" + urlencode(params), "application/json", opener))
        if not isinstance(body, dict) or "error" in body:
            raise ValueError("IMF PortWatch query failed")
        return body

    count = page(returnCountOnly="true").get("count")
    if type(count) is not int or not 0 < count <= 1_000_000:
        raise ValueError("IMF PortWatch count missing or outside supported range")
    rows, seen = [], set()
    kinds = ("total", "cargo", "tanker", "container", "general_cargo", "dry_bulk", "roro")
    while len(rows) < count:
        doc = page(returnGeometry="false", outFields="*", orderByFields="date,portid",
                   resultOffset=len(rows), resultRecordCount=2000)
        items = doc.get("features")
        if not isinstance(items, list) or not items or len(items) > min(2000, count - len(rows)):
            raise ValueError("IMF PortWatch page length differs from count")
        for feature in items:
            record = feature["attributes"]
            day = date(record["year"], record["month"], record["day"])
            port = record.get("portid")
            name = record.get("portname")
            if (not isinstance(port, str) or not re.fullmatch(r"chokepoint\d+", port)
                    or not isinstance(name, str) or not name.strip() or not start <= day <= end
                    or record.get("date") != day.isoformat() or (day, port) in seen):
                raise ValueError("invalid or duplicate IMF PortWatch observation")
            seen.add((day, port))
            row = {"date": day.isoformat(), "chokepoint": name}
            for kind in kinds:
                number = record["n_" + kind]
                capacity = record["capacity" if kind == "total" else "capacity_" + kind]
                if (type(number) is not int or number < 0 or type(capacity) not in (int, float)
                        or not math.isfinite(capacity) or capacity < 0):
                    raise ValueError("invalid IMF PortWatch count or capacity")
                row["vessels_" + kind] = number
                row["capacity_" + kind] = float(capacity)
            rows.append(row)
        if doc.get("exceededTransferLimit", False) is not (len(rows) < count):
            raise ValueError("IMF PortWatch pagination inconsistent with count")
    columns = ["date", "chokepoint"] + [prefix + kind for prefix in ("vessels_", "capacity_") for kind in kinds]
    return pa.Table.from_pylist(rows).select(columns).replace_schema_metadata({
        b"source": b"IMF PortWatch Daily_Chokepoints_Data", b"historical_point_in_time": b"false"})
