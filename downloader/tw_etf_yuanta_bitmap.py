"""Read the publisher's embedded monochrome characters in early Yuanta quarterly holdings."""

from bisect import bisect_right
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import re


# SHA, fund, balance date, as-filed report date, pages, positions and printed column footers.
REPORTS = {
    "/nas/t78fun/2015/A00005_05_06_00646_201504.pdf": (
        "8ef6084130ccb872a89160bbb0fb0d8a5906051d6f6aa177bb5aa5d0a05ed485",
        "00646",
        "2015-12-31",
        "2016-01-08",
        43,
        504,
        (576450, 1125646, "89.01"),
    ),
    "/nas/t78fun/2016/A00005_05_06_00646_201601.pdf": (
        "8cae0d00eac836a24963f23aced10a810ef8190e32236d3703592a1967dfb588",
        "00646",
        "2016-03-31",
        "2016-04-08",
        42,
        503,
        (644513, 1245116, "94.24"),
    ),
    "/nas/t78fun/2016/A00005_05_06_00646_201604.pdf": (
        "c8596f411308363a990e38c94473b47d1df8ad96e523bc432d4d1d8365b9226a",
        "00646",
        "2016-12-31",
        "2017-01-10",
        43,
        504,
        (435468, 922380, "95.74"),
    ),
    "/nas/t78fun/2016/A00005_05_06_00660_201602.pdf": (
        "535aaef4623e5ad55ae587355fb7aa90d85f34f24e346343e75b3176d733cc27",
        "00660",
        "2016-06-30",
        "2016-07-08",
        5,
        50,
        (585170, 365619, "87.14"),
    ),
}


def _cells(page, glyphs):
    import fitz
    import numpy as np
    from PIL import Image

    rules = [item["rect"] * page.rotation_matrix for item in page.get_drawings()]
    frame = max(rules, key=lambda rect: rect.width * rect.height)
    columns = [
        r
        for r in rules
        if r.height > 60 and r.width < 2 and frame.x0 + 10 < r.x0 < frame.x1 - 10
    ]
    cuts = sorted({round((r.x0 + r.x1) / 2, 1) for r in columns})
    if len(cuts) != 3:
        raise ValueError("Yuanta bitmap holdings column rules differ")
    # Each printed body row is about 30 points high. Exclude the 27-point header.
    top, bottom = min(r.y0 for r in columns) + 27, max(r.y1 for r in rules)
    rows = {}
    for block in page.get_text("dict", flags=fitz.TEXT_PRESERVE_IMAGES)["blocks"]:
        if block["type"] != 1:
            continue
        bbox = fitz.Rect(block["bbox"]) * page.rotation_matrix
        middle = (bbox.y0 + bbox.y1) / 2
        if not top <= middle <= bottom:
            continue
        line = next((y for y in rows if abs(y - middle) < 8), middle)
        columns = rows.setdefault(line, [[], [], [], []])
        with Image.open(io.BytesIO(block["image"])) as image:
            # The original PDF image masks encode ink as 1.
            pixels = np.asarray(image.convert("L")) > 128
        ink = np.flatnonzero(pixels.any(axis=0))
        if not len(ink):
            continue
        for group in np.split(ink, np.flatnonzero(np.diff(ink) > 1) + 1):
            left, right = int(group[0]), int(group[-1]) + 1
            mask = pixels[:, left:right]
            ys = np.flatnonzero(mask.any(axis=1))
            mask = mask[ys[0] : ys[-1] + 1]
            key = hashlib.sha256(
                str(mask.shape).encode("ascii") + np.packbits(mask).tobytes()
            ).hexdigest()[:16]
            if key not in glyphs:
                raise ValueError(
                    f"Unreviewed Yuanta bitmap character on page {page.number + 1}"
                )
            center = bbox.x0 + (left + right) / 2 * bbox.width / pixels.shape[1]
            columns[bisect_right(cuts, center)].append((center, glyphs[key]))
    for line in sorted(rows):
        cells = []
        for column, runs in enumerate(rows[line]):
            pieces, previous = [], None
            for center, char in sorted(runs):
                # Fixed advance is 4.8 points. A missing advance is a printed space.
                if column == 0 and previous is not None and center - previous > 7.22:
                    pieces.append(" ")
                pieces.append(char)
                previous = center
            cells.append("".join(pieces))
        yield cells


def holdings(document, raw: bytes, filing: dict) -> list[dict]:
    digest, symbol, period, published, pages, expected, totals = REPORTS[
        filing["filing_path"]
    ]
    if (
        hashlib.sha256(raw).hexdigest() != digest
        or document.page_count != pages
        or (
            filing["manager_code"],
            filing["fund_symbol"],
            filing["date"],
            filing["market"],
        )
        != ("A00005", symbol, period, "twse")
    ):
        raise ValueError("Yuanta bitmap source, fund or period differs")
    char_file = (
        Path(__file__).resolve().parents[1] / "configs/tw_etf_yuanta_bitmap_glyphs.json"
    )
    glyphs = {
        digest: char
        for char, shapes in json.loads(char_file.read_bytes()).items()
        for digest in shapes
    }
    rows, footer = [], None
    for page in document:
        for number, (name, shares, value, weight) in enumerate(_cells(page, glyphs), 1):
            if (
                not name
                or not all(
                    re.fullmatch(r"\d{1,3}(?:,\d{3})*|\d+", v) for v in (shares, value)
                )
                or not re.fullmatch(r"\d+\.\d{2}", weight)
                or footer is not None
            ):
                raise ValueError(f"Invalid Yuanta bitmap row on page {page.number + 1}")
            triple = (
                int(shares.replace(",", "")),
                int(value.replace(",", "")),
                Decimal(weight),
            )
            if name.replace(" ", "") == "合計":
                if page.number + 1 != pages:
                    raise ValueError("Yuanta printed subtotal precedes the last page")
                footer = triple
                continue
            rows.append(
                dict(
                    **filing,
                    holding_row=len(rows) + 1,
                    asset_type="stock",
                    asset_name=name,
                    quantity=triple[0],
                    quantity_unit="shares",
                    source_quantity_label="持股量(股)",
                    market_value_twd_thousands=triple[1],
                    market_value_fund_currency_thousands=None,
                    holding_weight_pct=triple[2],
                    source_page=page.number + 1,
                    source_page_row=number,
                    source_report_date=published,
                    source_read_method="yuanta_embedded_bitmap_glyphs_v1",
                )
            )
    summed = tuple(
        sum(r[key] for r in rows)
        for key in ("quantity", "market_value_twd_thousands", "holding_weight_pct")
    )
    if (
        len({r["asset_name"] for r in rows}) != expected
        or len(rows) != expected
        or summed != footer
        or footer != tuple(map(Decimal, totals))
    ):
        raise ValueError(
            "Yuanta bitmap positions or printed share, value and weight totals differ"
        )
    return rows
