"""Transcribe the verified 00667 2017-Q1 MOPS filing with outlined glyphs."""

from bisect import bisect_right
from decimal import Decimal
import hashlib
import re


FILING_PATH = "/nas/t78fun/2017/A00005_05_06_00667_201701.pdf"
FILING_SHA256 = "8934010cf00ded1141fc01f503b1c6706a22a90f5f61f5a4eabce3745c541f81"
PAGE_COUNT = 17

# The publisher converted each character to a black path. The normalized
# outlines below are identified from the original character shapes. Whitespace
# is recovered independently from the printed advance between outlines.
_GLYPHS = {
    "33197a6185": "W", "8463d2c34a": "O", "b14effede7": "R", "27e603136d": "I",
    "af9de9a423": "B", "e00ae9ba6e": "A", "3357a8bce5": "N", "9f287d3f8b": "K",
    "cac83f3d07": "1", "08d1897ed2": ",", "e905fbbf6c": "5", "d0c37ed78a": "4",
    "b274467414": "7", "9e48a8d8c5": "0", "18bf37c858": ".", "c2831c269b": "8",
    "99863c2eb7": "Y", "ac31f5540b": "U", "f1aa826dfe": "G", "ee0da96ef1": "L",
    "95931a52c1": "T", "69104d65cb": "D", "a308082d24": "6", "a8f5bca155": "2",
    "1b7d132db0": "S", "c14f011ab3": "M", "dec3fa1403": "H", "9271b08059": "C",
    "94ee52afdc": "P", "e18695a466": "E", "f8cb22a2f6": "J", "df52b4ba7c": "X",
    "b50cc1cf2a": "3", "90dbea5452": "9", "d6bc096c49": "-", "a435fe01db": "&",
    "694f5a71b6": "F", "483cbe7ee3": "V", "d7799657ef": "Z",
    "ffbb2e694c": "合", "65d3b13cdb": "計",
}
_COLUMNS = tuple(value / 3 for value in (248, 817, 1283, 1783, 2249))
_BODY_ROWS = tuple(value / 3 for value in (537, 627, 718, 808, 899, 989, 1080, 1171, 1261, 1352, 1442, 1533, 1621))
_LAST_ROWS = (*_BODY_ROWS[:5], 988 / 3, 1076 / 3)
_PRINTED_TOTAL = (Decimal(57044), Decimal(105795), Decimal("93.76"))


def _outline_key(drawing, fitz) -> str:
    rect = drawing["rect"]

    def relative(value):
        if isinstance(value, fitz.Point):
            return round((value.x - rect.x0) * 10), round((value.y - rect.y0) * 10)
        if isinstance(value, fitz.Rect):
            return relative(value.tl), relative(value.br)
        return value

    shape = tuple((item[0], *map(relative, item[1:])) for item in drawing["items"])
    return hashlib.sha256(repr(shape).encode("ascii")).hexdigest()[:10]


def _cells(page, fitz, boundaries: tuple[float, ...]) -> list[list[str]]:
    rows = [[[] for _ in range(4)] for _ in boundaries[1:]]
    rotation = page.rotation_matrix
    for drawing in page.get_drawings():
        rect = drawing["rect"] * rotation
        # Whole rules and frames extend across several cells.
        if rect.is_empty or rect.width > 20 or rect.height > 18:
            continue
        column = bisect_right(_COLUMNS, (rect.x0 + rect.x1) / 2) - 1
        row = bisect_right(boundaries, (rect.y0 + rect.y1) / 2) - 1
        if 0 <= column < 4 and 0 <= row < len(rows):
            char = _GLYPHS.get(_outline_key(drawing, fitz))
            if char is None or drawing.get("fill") != (0.0, 0.0, 0.0):
                raise ValueError(f"Unrecognized ETF outline at page {page.number + 1}, row {row + 1}")
            rows[row][column].append((rect.x0, char))

    fields = []
    for row in rows:
        values = []
        for column, glyphs in enumerate(row):
            value, prior = [], None
            for x, char in sorted(glyphs):
                if column == 0 and prior is not None and x - prior > 7.3:
                    value.append(" ")
                value.append(char)
                prior = x
            values.append("".join(value))
        fields.append(values)
    return fields


def parse_00667_quarter(document, filing: dict, source_sha256: str) -> list[dict]:
    import fitz

    if (source_sha256 != FILING_SHA256 or filing.get("filing_path") != FILING_PATH
            or filing.get("fund_symbol") != "00667" or filing.get("manager_code") != "A00005"
            or filing.get("date") != "2017-03-31" or filing.get("market") != "twse"
            or document.page_count != PAGE_COUNT):
        raise ValueError("Unverified 00667 quarter or original PDF")

    records = []
    totals = [Decimal(0), Decimal(0), Decimal(0)]
    footer = None
    for page in document:
        last = page.number == PAGE_COUNT - 1
        if page.rotation != 90 or (page.rect.width, page.rect.height) != (842, 595):
            raise ValueError("00667 PDF page geometry differs")
        for row, (name, shares, value, weight) in enumerate(_cells(page, fitz, _LAST_ROWS if last else _BODY_ROWS), 1):
            if (not re.fullmatch(r"(?:0|[1-9]\d{0,2}(?:,\d{3})*)", shares)
                    or not re.fullmatch(r"(?:0|[1-9]\d{0,2}(?:,\d{3})*)", value)
                    or not re.fullmatch(r"\d{1,2}\.\d{2}", weight)):
                raise ValueError(f"Incomplete 00667 numeric row at page {page.number + 1}, row {row}")
            amounts = tuple(Decimal(field.replace(",", "")) for field in (shares, value, weight))
            if last and row == len(_LAST_ROWS) - 1:
                if name.replace(" ", "") != "合計":
                    raise ValueError("00667 printed total row differs")
                footer = amounts
                continue
            if not re.fullmatch(r"[A-Z0-9 .&-]+", name):
                raise ValueError(f"Incomplete 00667 stock name at page {page.number + 1}, row {row}")
            totals = [before + amount for before, amount in zip(totals, amounts, strict=True)]
            records.append(dict(**filing, asset_type="stock", source_asset_type="股票", asset_name=name,
                                quantity=amounts[0], quantity_unit="shares", source_quantity_label="持股量(股)",
                                market_value_twd_thousands=amounts[1], market_value_fund_currency_thousands=None,
                                holding_weight_pct=amounts[2], holding_row=len(records) + 1,
                                source_report_date="2017-04-10", source_page=page.number + 1, source_page_row=row,
                                source_read_method="yuanta_ruled_vector_outline_ocr_v1",
                                source_identity_basis="pinned_mops_original_fund_code_and_quarter"))
    if len(records) != 197 or tuple(totals) != footer or footer != _PRINTED_TOTAL:
        raise ValueError("00667 parsed stocks do not reconcile to the printed totals")
    return records
