"""Read the archived A00004 quarterly portfolio tables (0080 and 0081)."""

from __future__ import annotations

import csv
from datetime import date
from decimal import Decimal
from functools import lru_cache
import io
import os
from pathlib import Path
import re
import subprocess
from unicodedata import normalize

import numpy as np
from PIL import Image


@lru_cache(maxsize=1)
def reviewed_scan_names() -> dict[str, dict[tuple[str, int, int], str]]:
    """Exact transcriptions indexed by original bytes and ruled-cell position."""
    path = Path(__file__).resolve().parents[1] / "configs/tw_etf_offshore_ocr_name_review.csv"
    reviews = {}
    with path.open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            digest, name = row["source_sha256"], row["asset_name"]
            cell = (row["asset_type"], int(row["source_page"]), int(row["source_page_row"]))
            if not re.fullmatch(r"[a-f0-9]{64}", digest) or not name or cell[0] not in {"stock", "sector_allocation"}:
                raise ValueError("Invalid reviewed scan evidence")
            cells = reviews.setdefault(digest, {})
            if cell in cells:
                raise ValueError("Duplicate reviewed scan cell")
            cells[cell] = name
    return reviews


def apply_reviewed_scan_names(rows: list[dict], digest: str) -> list[dict]:
    reviews = reviewed_scan_names().get(digest, {})
    if not reviews:
        return rows
    hits = set()
    for row in rows:
        cell = (row["asset_type"], row["source_page"], row["source_page_row"])
        if cell in reviews:
            if row.get("source_name_blank") or cell in hits:
                raise ValueError("Reviewed label points to a blank or duplicate scan cell")
            row["asset_name"] = reviews[cell]
            row["source_name_visual_review"] = True
            hits.add(cell)
    if hits != reviews.keys():
        raise ValueError("Scan geometry differs from its visual review")
    return rows


def _line_centers(mask: np.ndarray) -> list[int]:
    points = np.flatnonzero(mask)
    return [int(np.median(group)) for group in np.split(points, np.where(np.diff(points) != 1)[0] + 1)
            if len(group)]


def _ocr(image: np.ndarray, *, language: str, psm: int, whitelist: str = "", tsv: bool = False) -> str:
    encoded = io.BytesIO()
    Image.fromarray(np.pad(image, 12, constant_values=255)).save(encoded, format="PNG")
    command = ["tesseract", "stdin", "stdout", "-l", language, "--psm", str(psm), "--dpi", "240"]
    if whitelist:
        command.extend(("-c", f"tessedit_char_whitelist={whitelist}"))
    if tsv:
        command.append("tsv")
    try:
        result = subprocess.run(command, input=encoded.getvalue(), capture_output=True, timeout=30,
                                env={**os.environ, "OMP_THREAD_LIMIT": "1"}, check=True)
    except (OSError, subprocess.SubprocessError) as error:
        raise ValueError(f"Offshore ETF OCR unavailable: {type(error).__name__}") from error
    return result.stdout.decode()


def _ocr_column(cells: list[np.ndarray], language: str, *, psm: int = 6,
                whitelist: str = "", binary: bool = False, word_separator: str = "") -> list[str]:
    stride = max(cell.shape[0] for cell in cells) + 20
    width = max(cell.shape[1] for cell in cells)
    canvas = np.full((len(cells) * stride, width), 255, dtype=np.uint8)
    for index, cell in enumerate(cells):
        top = index * stride + 10
        canvas[top:top + cell.shape[0], width - cell.shape[1]:] = np.where(cell < 170, 0, 255) if binary else cell
    result = [[] for _ in cells]
    body = _ocr(canvas, language=language, psm=psm, whitelist=whitelist, tsv=True)
    for word in csv.DictReader(io.StringIO(body), delimiter="\t"):
        text = word["text"].strip()
        if not text:
            continue
        center = int(word["top"]) + int(word["height"]) / 2 - 12
        index = int(center // stride)
        if 0 <= index < len(cells):
            result[index].append((int(word["left"]), text))
    return [word_separator.join(text for _, text in sorted(words)) for words in result]


def _percent(cell: str) -> Decimal | None:
    cell = normalize("NFKC", cell).strip()
    # The source profile prints every weight to two places. Both OCR passes
    # sometimes drop the small printed decimal point on a clean raster.
    if re.fullmatch(r"(?:0|[1-9][0-9]?)[0-9]{2}%", cell):
        cell = f"{cell[:-3]}.{cell[-3:]}"
    if not re.fullmatch(r"(?:0|[1-9][0-9]?)\.[0-9]{2}%", cell):
        return None
    return Decimal(cell[:-1])


def _weight_total(weights: list[Decimal]) -> bool:
    # Each entry is printed to two decimals. The grid must account for the
    # whole allocation within the maximum sum of independent rounding errors.
    return bool(weights) and abs(sum(weights) - Decimal(100)) <= Decimal("0.005") * len(weights)


def _digit_glyphs(cell: np.ndarray) -> list[np.ndarray]:
    dark = cell < 148
    points = np.flatnonzero(dark.any(axis=0))
    spans = np.split(points, np.where(np.diff(points) != 1)[0] + 1)
    if len(spans) not in (5, 6) or not 2 <= len(spans[-4]) <= 6 or len(spans[-1]) < 19:
        return []
    glyphs = []
    for columns in (*spans[:-4], *spans[-3:-1]):
        glyph = dark[:, columns]
        ys = np.flatnonzero(glyph.any(axis=1))
        if not 19 <= len(ys) <= 36:
            return []
        im = Image.fromarray(glyph[ys[0]:ys[-1] + 1].astype(np.uint8) * 255)
        glyphs.append(np.asarray(im.resize((16, 24), Image.Resampling.BILINEAR), dtype=np.float32) / 255)
    return glyphs


def _read_weights(stock: list[np.ndarray], sector: list[np.ndarray]) -> tuple[list[Decimal], list[Decimal]]:
    cells = stock + sector
    first = _ocr_column(cells, "eng", whitelist="0123456789.%")
    second = _ocr_column(cells, "eng", psm=11, whitelist="0123456789.%", binary=True)
    glyphs = [_digit_glyphs(cell) for cell in cells]
    samples = {}
    for digits, a, b in zip(glyphs, first, second, strict=True):
        if a == b and re.fullmatch(r"\d{1,2}\.\d{2}%", a) and len(digits) == len(a) - 2:
            for number, glyph in zip(a[:-1].replace(".", ""), digits, strict=True):
                samples.setdefault(number, []).append(glyph)
    prototypes = {number: np.median(items, axis=0) for number, items in samples.items() if len(items) >= 2}

    def read_glyphs(positions):
        numbers = []
        for glyph in positions:
            closest = sorted((float(np.abs(glyph - model).mean()), number) for number, model in prototypes.items())
            if len(closest) < 2 or closest[0][0] > 0.20 or closest[1][0] - closest[0][0] < 0.04:
                return None
            numbers.append(closest[0][1])
        return _percent("".join(numbers) + "%") if numbers else None

    values = []
    for cell, glyph, a, b in zip(cells, glyphs, first, second, strict=True):
        x, y = _percent(a), _percent(b)
        g = read_glyphs(glyph)
        if g is not None:
            x = g
        elif x is None or x != y:
            larger = np.repeat(np.repeat(cell, 2, axis=0), 2, axis=1)
            z = _percent(_ocr(larger, language="eng", psm=7, whitelist="0123456789.%"))
            if z is None or z not in (x, y):
                raise ValueError(f"Unresolved offshore OCR weight at row {len(values) + 1}: {a!r}, {b!r}")
            x = z
        values.append(x)
    stock_weights, sector_weights = values[:len(stock)], values[len(stock):]
    for weights in (stock_weights, sector_weights):
        if not _weight_total(weights) or weights != sorted(weights, reverse=True):
            raise ValueError(f"Offshore OCR weights differ from the reported allocation: {sum(weights)}")
    return stock_weights, sector_weights


def _read_names(cells: list[np.ndarray]) -> list[tuple[str | None, str, str]]:
    def clean(text):
        return re.sub(r"\s+", "", normalize("NFKC", text)).strip("|_")

    def valid(text):
        return (text == "HTSC" or bool(re.search(r"[\u3400-\u9fff]", text))) and bool(
            re.fullmatch(r"[\u3400-\u9fffA-Z0-9()&.·-]{2,50}", text)
        )

    first = [clean(s) for s in _ocr_column(cells, "chi_tra")]
    second = [clean(s) for s in _ocr_column(cells, "chi_tra+eng", binary=True)]
    disagreement = [i for i, (cell, a, b) in enumerate(zip(cells, first, second, strict=True))
                    if np.any(cell < 128) and (a != b or not valid(a))]
    alternate = {}
    if disagreement:
        crops = [cells[i] for i in disagreement]
        third = _ocr_column(crops, "chi_tra", psm=11, binary=True)
        alternate = dict(zip(disagreement, map(clean, third), strict=True))
    names = []
    for i, (cell, a, b) in enumerate(zip(cells, first, second, strict=True)):
        if not np.any(cell < 128):
            names.append((None, a, b))
            continue
        if a == b and valid(a):
            names.append((a, a, b))
            continue
        extra = alternate[i]
        if extra in (a, b) and valid(extra):
            names.append((extra, a, b))
            continue
        c = clean(_ocr(cell, language="chi_tra", psm=7))
        if c in (a, b, extra) and valid(c):
            names.append((c, a, b))
            continue
        enlarged = np.repeat(np.repeat(cell, 2, axis=0), 2, axis=1)
        d = clean(_ocr(enlarged, language="chi_tra+eng", psm=13))
        names.append((d if d in (a, b, c, extra) and valid(d) else None, a, b))
    return names


def parse_offshore_scan(document, filing: dict) -> list[dict]:
    import fitz

    if (filing["fund_symbol"] not in {"0080", "0081"} or filing.get("manager_code") != "A00004"
            or filing.get("market") != "twse" or not filing.get("filing_path", "").startswith("/nas/t78fun/")):
        raise ValueError("Unreviewed scanned ETF filing identity")
    if document.page_count != 2:
        raise ValueError("Unexpected offshore scan page count")
    period = date.fromisoformat(filing["date"])
    columns = [[] for _ in range(5)]
    stocks_at = []
    sectors_at = []
    unlabelled_stocks = set()
    x_lines = None
    for page in document:
        if page.get_text().strip() or len(page.get_images()) != 1:
            raise ValueError("Unexpected offshore scan page contents")
        pix = page.get_pixmap(matrix=fitz.Matrix(3, 3), colorspace=fitz.csGRAY, alpha=False)
        pixels = np.frombuffer(pix.samples, dtype=np.uint8).reshape(pix.height, pix.width)
        dark = pixels < 128
        ys = _line_centers(dark.mean(axis=1) > 0.65)
        if len(ys) < 2 or any(not 44 <= y1 - y0 <= 50 for y0, y1 in zip(ys, ys[1:])):
            raise ValueError("Offshore scan does not have the expected row grid")
        xs = _line_centers(dark[ys[0]:ys[-1]].mean(axis=0) > 0.75)
        if page.number == 0:
            if len(xs) != 6:
                raise ValueError("Offshore scan does not have five columns")
            x_lines = xs
            head = pixels[ys[0] - 115:ys[0] - 2]
            quarter = '一二三四'[(period.month - 1) // 3]
            clock = re.sub(r"\s+", "", _ocr(head[:, xs[0]:xs[1] + 42], language="chi_tra+eng", psm=6))
            issuer = _ocr(head[:, xs[2] - 8:xs[-1]], language="eng", psm=6)
            if f"{period.year}第{quarter}季" not in clock or not re.search(r"A00004(?!\d)", issuer):
                raise ValueError(f"Offshore scan quarter or issuer differs: {clock!r}, {issuer.strip()!r}")
            ys = ys[1:]
        elif x_lines is None or not all(line in xs for line in x_lines):
            raise ValueError("Offshore continuation has a different grid")
        for row_no, (top, bottom) in enumerate(zip(ys, ys[1:]), 1):
            cells = [pixels[top + 4:bottom - 4, left + 4:right - 4]
                     for left, right in zip(x_lines, x_lines[1:])]
            venue, name, weight = [np.any(cell < 128) for cell in cells[:3]]
            if not weight or name != venue:
                raise ValueError("Offshore scan stock grid has a missing source cell")
            if not name:
                unlabelled_stocks.add(len(stocks_at))
            stocks_at.append((page.number + 1, row_no))
            for target, cell in zip(columns[:3], cells[:3], strict=True):
                target.append(cell)
            active = [np.count_nonzero(cell < 128) > 8 for cell in cells[3:]]
            if any(active):
                if not all(active) or page.number != 0 or row_no != len(sectors_at) + 1:
                    raise ValueError("Offshore sector grid differs from its source layout")
                sectors_at.append((page.number + 1, row_no))
                for target, cell in zip(columns[3:], cells[3:], strict=True):
                    target.append(cell)
    venues = _ocr_column(columns[0], "eng")
    if any(label != ("" if index in unlabelled_stocks else "SEHK") for index, label in enumerate(venues)):
        raise ValueError("Offshore scan has an unreviewed exchange label")
    stock_weights, sector_weights = _read_weights(columns[2], columns[4])
    stock_names, sector_names = _read_names(columns[1]), _read_names(columns[3])
    # The historical template prints no ETF name or code. The exact MOPS
    # index binds the scan; the two series' native top constituents detect
    # an accidental cross-link between these quarter-matched A00004 PDFs.
    anchors = " ".join(text for name, a, b in stock_names[:12] for text in (name or "", a, b))
    has_hk = bool(re.search(r"[匯滙]豐控股|騰訊控股", anchors))
    has_h_shares = any(text in anchors for text in ("中國建設銀行", "中國工商銀行"))
    if not has_h_shares or has_hk != (filing["fund_symbol"] == "0081"):
        raise ValueError("Offshore scan constituents do not corroborate its indexed fund")
    rows = []
    for kind, names, weights, positions in (("stock", stock_names, stock_weights, stocks_at),
                                             ("sector_allocation", sector_names, sector_weights, sectors_at)):
        for i, ((name, a, b), weight, (page, row)) in enumerate(zip(names, weights, positions, strict=True)):
            blank = kind == "stock" and i in unlabelled_stocks
            row_kind = "unlabeled_allocation" if blank else kind
            source_kind = None if blank else "SEHK" if kind == "stock" else "產業類別"
            rows.append(dict(**filing, asset_type=row_kind, source_asset_type=source_kind,
                             asset_name=name, quantity=None, quantity_unit=None, source_quantity_label=None,
                             market_value_twd_thousands=None, market_value_fund_currency_thousands=None,
                             holding_weight_pct=weight, holding_row=len(rows) + 1, source_report_date=None,
                             source_identity_basis="mops_index_issuer_quarter_and_constituents",
                             source_read_method="offshore_ruled_scan_two_pass_v1", source_page=page, source_page_row=row,
                             source_name_blank=blank,
                             source_name_ocr_a=a, source_name_ocr_b=b))
    return rows
