"""Parse the exchange exports and the issuer-reported MOPS ETF tables."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
from itertools import islice
from pathlib import Path
from unicodedata import normalize
from zipfile import BadZipFile, ZipFile

from bs4 import BeautifulSoup


def _csv_rows(raw: bytes) -> list[list[str]]:
    try:
        body = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        body = raw.decode("cp950")
    return [row for row in csv.reader(io.StringIO(body, newline="")) if any(c.strip() for c in row)]


def twse_empty_default_export(raw: bytes) -> bool:
    soup = BeautifulSoup(raw, "lxml", from_encoding="utf-8")
    body = soup.body
    return body is not None and body.get_text(" ", strip=True).rstrip("!！") in {"很抱歉，沒有符合條件的資料", "沒有符合條件的資料"}


class SettlementMaintenance(ValueError):
    """The exchange returned its maintenance notice instead of an export."""



def _roc_date(value: str) -> str:
    match = re.fullmatch(r"(\d{2,3})[/.](\d{1,2})[/.](\d{1,2})", value.strip())
    if not match:
        raise ValueError(f"Invalid official ROC date: {value!r}")
    year, month, day = map(int, match.groups())
    return date(year + 1911, month, day).isoformat()


def _integer(value: str) -> int:
    if not re.fullmatch(r"-?(?:\d+|\d{1,3}(?:,\d{3})+)", value.strip()):
        raise ValueError(f"Invalid official integer: {value!r}")
    return int(value.replace(",", ""))


def _symbol(value: str) -> str:
    code = value.strip()
    # TWSE CSV uses the spreadsheet text wrapper for zero-prefixed codes.
    if re.fullmatch(r'="[A-Z0-9]{4,12}"', code):
        code = code[2:-1]
    if not re.fullmatch(r"[A-Z0-9]{4,12}", code):
        raise ValueError(f"Invalid official security identifier: {value!r}")
    return code


def settlement_defaults(raw: bytes, market: str, start: date, end: date) -> list[dict]:
    if market == "twse" and raw.lstrip().startswith(b"<") and "網站維護中".encode() in raw[:8192]:
        page = BeautifulSoup(raw, "lxml", from_encoding="utf-8")
        if page.title and page.title.get_text(strip=True) == "網站維護中 - 臺灣證券交易所":
            raise SettlementMaintenance(hashlib.sha256(raw).hexdigest())
    rows = _csv_rows(raw)
    if not rows:
        raise ValueError("Missing official settlement-default export")
    dates = re.findall(r"(\d{2,3})[年/](\d{1,2})[月/](\d{1,2})", " ".join(rows[0]))
    if [_roc_date("/".join(parts)) for parts in dates] != [start.isoformat(), end.isoformat()]:
        raise ValueError("Settlement-default export does not echo the requested date range")
    market_fields = ["申報日期", "買進、賣出合計總金額", "買進、賣出相抵後金額", ""]
    if market == "tpex":
        market_fields = ["申報日期", "類別", *market_fields[1:3]]
    security_fields = ["申報日期", "證券代號", "證券名稱", "證券商名稱", "個股違約總金額(註1)"]
    if market == "tpex":
        security_fields[1:3] = reversed(security_fields[1:3])
    section = None
    sections = set()
    output = []
    market_positions = {}
    for row in rows[1:]:
        if row[:4] == market_fields:
            section = "market"
            sections.add(section)
        elif row[:5] == security_fields:
            section = "security_threshold"
            sections.add(section)
        elif row[0].startswith(("證券商申報", "個股達", "備註", "違約資訊", "前揭", "註", "總計")) or "個股達違約" in row[0]:
            continue
        else:
            day = _roc_date(row[0])
            if not start <= date.fromisoformat(day) <= end:
                raise ValueError(f"Report date {day} outside requested range")
            if section == "market" and len(row) >= 4:
                venue, gross, net, auxiliary = ("twse", row[1], row[2], row[3]) if market == "twse" else (
                    {"上櫃": "tpex", "興櫃": "emerging"}[row[1]], row[2], row[3], ""
                )
                gross, net = _integer(gross), _integer(net)
                if gross < 0 or abs(net) > gross:
                    raise ValueError(f"Invalid default amounts in {venue} on {day}")
                key = (day, venue)
                market_positions[key] = position = market_positions.get(key, 0) + 1
                output.append(dict(date=day, market=venue, report_type=section,
                                   symbol=None, security_name=None, reporting_brokers=None,
                                   gross_twd=gross, net_twd=net, security_default_twd=None,
                                   source_unlabeled_value=auxiliary.strip() or None,
                                   source_market_position=position))
            elif section == "security_threshold" and len(row) >= 5:
                code, name = (row[1], row[2]) if market == "twse" else (row[2], row[1])
                amount = _integer(row[4])
                if amount < 0 or not name.strip():
                    raise ValueError(f"Invalid security disclosure on {day}")
                output.append(dict(date=day, market=market if market == "twse" else "tpex_reporting_jurisdiction",
                                   report_type=section, symbol=_symbol(code), security_name=name.strip(),
                                   reporting_brokers=row[3].strip() or None, gross_twd=None, net_twd=None,
                                   security_default_twd=amount, source_unlabeled_value=None,
                                   source_market_position=None))
            else:
                raise ValueError("Unexpected exchange settlement-default row")
    if sections != {"market", "security_threshold"}:
        raise ValueError("Missing market totals or disclosure section in official export")
    for (day, venue), count in market_positions.items():
        if count > 1 and venue != "emerging":
            raise ValueError(f"Repeated exchange market total for {day} {venue}")
    return output


def tpex_recurring_rank(raw: bytes, month: date) -> list[dict]:
    rows = _csv_rows(raw)
    expected = f"{month.year - 1911}/{month.month:02d}"
    if (len(rows) < 4 or rows[0] != ["定期定額交易戶數統計排行月報表"]
            or rows[1] != [f"資料日期:{expected}"]
            or rows[2] != ["排行", "股票代號", "股票名稱", "股票交易戶數", "ETF代號", "ETF名稱", "ETF交易戶數"]):
        raise ValueError(f"Unexpected TPEx recurring-investment heading for {expected}")
    output = []
    keys = set()
    count_heading = re.fullmatch(r"共(\d+)筆", rows[-1][0])
    body = rows[3:-1]
    if not count_heading or int(count_heading[1]) != len(body):
        raise ValueError("TPEx recurring-investment export is truncated or has no row total")
    for row in body:
        if len(row) != 7:
            raise ValueError("Unexpected TPEx recurring-investment columns")
        rank = _integer(row[0])
        for instrument, index in (("stock", 1), ("etf", 4)):
            code, name, accounts = (cell.strip() for cell in row[index:index + 3])
            if not any((code, name, accounts)):
                continue
            count = _integer(accounts)
            if rank < 1 or count < 0 or not name or (instrument, rank) in keys:
                raise ValueError("Invalid TPEx recurring-investment rank")
            keys.add((instrument, rank))
            output.append(dict(report_month=month.isoformat()[:7], instrument_type=instrument,
                               rank=rank, symbol=_symbol(code), name=name, trading_accounts=count))
    return output


def _percent(value: str) -> Decimal:
    match = re.fullmatch(r"(-?\d+(?:\.\d+)?)\s*[%％]", value)
    if not match:
        raise ValueError(f"Invalid official holding weight: {value!r}")
    return Decimal(match[1])


def mops_etf_holdings(raw: bytes, period: date) -> list[dict]:
    soup = BeautifulSoup(raw, "lxml", from_encoding="utf-8")
    funds = soup.select("table.noBorder")
    holdings = soup.select("table.hasBorder")
    if not funds and not holdings and soup.find("h4", string=lambda s: s and s.strip() == "查無符合條件之資料"):
        return []
    if not funds or len(funds) != len(holdings):
        raise ValueError("ETF report did not return complete fund/holding tables")
    quarter = (period.month - 1) // 3 + 1
    subject = f"民國{period.year - 1911}年第{quarter}季"
    rows = []
    for fund, table in zip(funds, holdings, strict=True):
        labels = [cell.get_text(" ", strip=True) for cell in fund.find_all("td")]
        if len(labels) != 4 or labels[0] != subject or not labels[1]:
            raise ValueError(f"Unexpected MOPS fund and period: {labels[:2]}")
        manager = re.fullmatch(r"公司代號[：:]\s*([A-Z0-9]+)", labels[2])
        if not manager or not labels[3].startswith("公司名稱"):
            raise ValueError("Missing MOPS manager identity")
        trs = table.find_all("tr")
        fields = [cell.get_text(" ", strip=True) for cell in trs[0].find_all(["td", "th"])]
        has_code = "股票代號" in fields
        expected = ["股票種類", *(["股票代號"] if has_code else []), "股票名稱", "持股比率", "產業類別", "持股比率"]
        if fields != expected:
            raise ValueError(f"Unexpected MOPS holding columns: {fields}")
        asset_market = ""
        for tr in trs[1:]:
            cells = [cell.get_text(" ", strip=True) for cell in tr.find_all(["td", "th"], recursive=False)]
            if not cells or cells[0].startswith(("小計", "總計")):
                continue
            if len(cells) == len(fields):
                asset_market = cells.pop(0)
            if not asset_market or len(cells) != len(fields) - 1:
                raise ValueError("Unexpected holding section or row width")
            code = _symbol(cells.pop(0)) if has_code else None
            name, weight, industry, industry_weight = cells
            if not name:
                raise ValueError("Missing underlying instrument name")
            rows.append(dict(date=period.isoformat(), fund_name=labels[1], manager_code=manager[1],
                             manager_name=re.sub(r"^公司名稱[：:]\s*", "", labels[3]),
                             asset_market=asset_market, asset_symbol=code, asset_name=name,
                             holding_weight_pct=_percent(weight), industry=industry or None,
                             industry_weight_pct=_percent(industry_weight) if industry_weight not in {"", "---%"} else None))
    return rows


_MOPS_QUARTERLY_PDF = re.compile(
    r"/nas/(?P<venue>o_)?t78fun/(?P<year>\d{4})/(?P<manager>[A-Z0-9]+)_\d{2}_06_"
    r"(?P<fund>[A-Z0-9]{4,12})_(?P=year)0(?P<quarter>[1-4])\.pdf"
)


def mops_etf_filing_index(raw: bytes, period: date, market: str) -> list[dict]:
    soup = BeautifulSoup(raw, "lxml", from_encoding="utf-8")
    tables = soup.select("table.hasBorder")
    if not tables and soup.body:
        message = soup.body.get_text(" ", strip=True)
        empty_offshore = f"民國 {period.year - 1911} 年 {(period.month - 1) // 3 + 1:02d} 季 基金每季持股明細表 查無資料"
        if message == empty_offshore or re.fullmatch(r"(?:(?:櫃買)?基金每季投資資產及比率明細表 )?查無資料", message):
            return []
    result: dict[str, dict] = {}
    for table in tables:
        heading, *rows = table.find_all("tr")
        if [cell.get_text(" ", strip=True) for cell in heading.find_all(["td", "th"])] != ["公司名稱", "基金名稱", "電子檔案"]:
            raise ValueError("Unexpected MOPS holdings filing index heading")
        manager_name = ""
        for row in rows:
            cells = row.find_all("td", recursive=False)
            if len(cells) == 3:
                manager_name = cells.pop(0).get_text(" ", strip=True)
            anchor = cells[1].find("a", href=True) if len(cells) == 2 else None
            path = anchor["href"] if anchor else ""
            filing = _MOPS_QUARTERLY_PDF.fullmatch(path)
            if (not manager_name or not filing or ("tpex" if filing["venue"] else "twse") != market
                    or int(filing["year"]) != period.year or int(filing["quarter"]) != (period.month - 1) // 3 + 1):
                raise ValueError(f"MOPS quarterly filing identity mismatch for {market} {period}: {path}")
            name = cells[0].get_text(" ", strip=True)
            if not name:
                raise ValueError("MOPS quarterly filing omitted the fund name")
            record = dict(date=period.isoformat(), market=market, fund_symbol=filing["fund"], fund_name=name,
                          manager_code=filing["manager"], manager_name=manager_name, filing_path=path)
            if result.setdefault(path, record) != record:
                raise ValueError(f"Conflicting MOPS quarterly filing metadata: {path}")
    if not result:
        raise ValueError("MOPS did not return a recognized holdings index or source-empty notice")
    return list(result.values())


def _must_text(value: str | None) -> str:
    return "" if value is None else " ".join(value.split())


def _pdf_holding_number(value: str | None) -> Decimal | None:
    cell = normalize("NFKC", _must_text(value)).replace("−", "-").replace("%", "").strip()
    if cell in {"", "-", "--", "---", "─", "—", "–", "―", "N/A"}:
        return None
    if not re.fullmatch(r"-?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?", cell):
        raise ValueError(f"Unexpected PDF holdings number: {cell!r}")
    return Decimal(cell.replace(",", ""))


def _pdf_column_intervals(table, columns: tuple[int, ...]) -> tuple[tuple[float, float], ...] | None:
    for row in getattr(table, "rows", ()):
        if len(row.cells) > columns[-1] and all(row.cells[index] is not None for index in columns):
            return tuple((row.cells[index][0], row.cells[index][2]) for index in columns)
    return None


_MOPS_PRINTED_FUND_TITLES = {
    ("A00022", "00649"): "復華恒生基金持股明細表",
    ("A00022", "00712"): "復華富時不動產證券化基金持股明細表",
    ("A00022", "00767"): "復華美國金融服務業股票ETF基金持股明細表",
    ("A00022", "00924"): "復華美國標普500成長ETF基金持股明細表",
    ("A00022", "00949"): "復華日本護城河優勢龍頭企業ETF基金持股明細表",
}

CATHAY_HALF_YEAR_FILING_PATH = "/nas/t78fun/2018/A00037_06_06_00658L_201802.pdf"
CATHAY_HALF_YEAR_FILENAME = "2018_02_A00037_D49.pdf"
CATHAY_HALF_YEAR_SHA256 = "909a1d0fb30aa597ee8aabc0104d20fdd63316c0537c305963cc1985ddc079b6"
CATHAY_HALF_YEAR_DOCUMENTS = (
    "https://doc.twse.com.tw/server-java/t57sb01?step=1&colorchg=1&co_id=A00037&year=107&mtype=D&CK=2&fund_no="
)
CATHAY_00657_CLOSE_SOURCE = (
    "https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY?date=20180601&stockNo=00657&response=json"
)
CATHAY_HALF_YEAR_COMPLETE_COVERAGE = "reviewed_official_investments_and_related_positions"

CATHAY_ANNUAL_REPORTS = {
    "/nas/t78fun/2017/A00037_05_06_00636_201702.pdf": (
        "2017_02_A00037_D41.pdf", "ca9ac1617cd6bf79e84701e99f74cb7d01803318025ae1cc322ca87edf1fcc78",
        "00636", "2017-06-30", "2017-08-11T17:17:51+08:00"),
    "/nas/t78fun/2024/A00037_05_06_00636_202404.pdf": (
        "2024_04_A00037_D41.pdf", "afed423732ba87951b8441dd240ba46436a0077dbb61a80660a29f744d4426db",
        "00636", "2024-12-31", "2025-02-25T16:39:54+08:00"),
    "/nas/t78fun/2022/A00037_05_06_00770_202204.pdf": (
        "2022_04_A00037_D62.pdf", "9d2e89a3649dd9baaf078a2c2519faf29acef41235eea7bed47b14eb3c9a72ff",
        "00770", "2022-12-31", "2023-02-23T13:54:20+08:00"),
    "/nas/t78fun/2018/A00037_06_06_00669R_201804.pdf": (
        "2018_04_A00037_D52.pdf", "951ca58f8f23821e18d3badeffb16acc6441887d70168e2138a397f6090711ba",
        "00669R", "2018-12-31", "2019-02-25T13:58:55+08:00"),
    "/nas/t78fun/2023/A00037_06_06_00663L_202304.pdf": (
        "2023_04_A00037_D50.pdf", "986b0a7f6ff3090c6eae29243fd839feb95a973a2810b367bf6e877bf8260163",
        "00663L", "2023-12-31", "2024-02-26T10:01:27+08:00"),
}

FUBON_REVIEWED_SCAN_PATH = "/nas/t78fun/2014/A00010_06_06_00633L_201404.pdf"
FUBON_REVIEWED_SCAN_SHA256 = "4790b01d5b6779e59ba95401a0432425f470b6866a16c889d9b8b57d630f49b9"
FUBON_REVIEWED_SCANS = {
    FUBON_REVIEWED_SCAN_PATH: (FUBON_REVIEWED_SCAN_SHA256, "00633L", "2014-12-31", "2015-01-12",
        15_744_908, "229.51", (("富時中國A50指數期貨", 34_865, 12_864_852, "187.52"),
        ("FB上証", 26_672_000, 844_969, "12.32"), ("附買回債券", None, 745_704, "10.87"), ("現金", None, 1_289_383, "18.8"))),
    "/nas/t78fun/2014/A00010_06_06_00634R_201404.pdf": (
        "238941960bc4e08035564b4ce0271c1976426e1e0bea64de00f2a2a0523eb851", "00634R", "2014-12-31", "2015-01-12",
        2_667_637, "171.83", (("富時中國A50指數期貨", 4_210, 1_553_450, "100.06"),
        ("附買回債券", None, 357_327, "23.02"), ("現金", None, 756_860, "48.75"))),
    "/nas/t78fun/2015/A00010_06_06_00633L_201501.pdf": (
        "eb88ddaa6fcf520cade8a60664a9b6556aaab186ce5baf761982e8e2a2b827b1", "00633L", "2015-03-31", "2015-04-10",
        38_705_160, "234.88", (("富時中國A50指數期貨", 84_556, 31_582_925, "191.66"),
        ("FB上証", 46_507_000, 1_641_697, "9.96"), ("附買回債券", None, 1_218_713, "7.4"), ("現金", None, 4_261_825, "25.86"))),
    "/nas/t78fun/2015/A00010_06_06_00634R_201501.pdf": (
        "b75ae86696249c79428f4141e3ad06041f0ab8f1628ae59cff121d68b02dc9c2", "00634R", "2015-03-31", "2015-04-10",
        3_908_695, "175.5", (("富時中國A50指數期貨", 5_920, 2_211_208, "99.28"),
        ("附買回債券", None, 212_401, "9.54"), ("現金", None, 1_485_086, "66.68"))),
}
CTBC_REVIEWED_SCAN_PATH = "/nas/o_t78fun/2019/A00026_04_06_00796B_201904.pdf"
CTBC_REVIEWED_SCAN_SHA256 = "7711fd00cdaf158e56c94e6df824f207073774c7034ca6021c2035a86b0cdc69"
FUBON_INDIA_REVIEWED_PATH = "/nas/t78fun/2019/A00010_05_06_00652_201903.pdf"


def _fubon_india_equities(document, raw: bytes, filing: dict) -> list[dict]:
    if (hashlib.sha256(raw).hexdigest() != "57df044ffd061a071ca83f93fcd8e3edafe415c7b69439da7eafc297ba3a6693"
            or (filing["fund_symbol"], filing["date"], filing["manager_code"], filing["market"])
            != ("00652", "2019-09-30", "A00010", "twse") or document.page_count != 4):
        raise ValueError("Fubon India scan does not match the reviewed filing")
    review = Path(__file__).resolve().parents[1] / "configs/tw_etf_fubon_00652_2019q3_scan_review.csv"
    cells = review.read_bytes()
    if hashlib.sha256(cells).hexdigest() != "7970507c2f6740b6f1a54ad996ecce0797b08de795f25a74a4bfa5a082263cb2":
        raise ValueError("Fubon India reviewed cells changed")
    rows, pages = [], Counter()
    for cell in csv.DictReader(io.StringIO(cells.decode("utf-8"))):
        page = int(cell["page"])
        pages[page] += 1
        rows.append(dict(**filing, asset_type="stock", asset_name=cell["asset_name"], quantity=int(cell["shares"]),
                         quantity_unit="shares", source_quantity_label="持股量(股)", source_report_date="2019-10-08",
                         market_value_twd_thousands=Decimal(cell["twd_thousands"]),
                         market_value_fund_currency_thousands=None, holding_weight_pct=Decimal(cell["weight_pct"]),
                         source_page=page, source_page_row=pages[page], holding_row=len(rows)+1,
                         source_read_method="fubon_scanned_cells_reviewed_v1"))
    if pages != {1: 11, 2: 16, 3: 15, 4: 8} or sum(row["market_value_twd_thousands"] for row in rows) != 376155:
        raise ValueError("Fubon India scan review does not cover all printed equities")
    return rows


def _ranked_top_five(document, filing: dict) -> list[dict] | None:
    """A monthly ranking inside a quarterly index supplies only five observed weights."""
    if document.page_count != 1 or filing.get("manager_code") not in {"A00001", "A00005", "A00026", "A00047", "5801"}:
        return None
    page = document[0]
    text = re.sub(r"\s+", "", normalize("NFKC", page.get_text()))
    if "名次" not in text or "合計" not in text:
        return None
    groups = page.find_tables().tables
    if len(groups) != 1:
        return None
    table = [[re.sub(r"\s+", "", normalize("NFKC", cell or "")) for cell in row] for row in groups[0].extract()]
    if len(table) < 2 or len(table[0]) not in (3, 4):
        return None
    if set(re.findall(r"代號:?\s*(00\d+[A-Z]?)\b", text)) != {filing["fund_symbol"]}:
        return None
    period = date.fromisoformat(filing["date"])
    report_date = None
    if len(table[0]) == 4:
        if (len(table) != 8 or table[0][0] != f"民國{period.year-1911}年{period.month:02}月"
                or table[1][:2] != ["基金名稱", "名次"] or table[1][2] not in {"股票名稱", "債券名稱"}
                or table[1][3].replace("(", "").replace(")", "") != "基金佔淨資產價值之比例%"
                or table[-1][0] != "合計"):
            return None
        clock = re.fullmatch(r"申報日期:(\d{2,4}/\d{1,2}/\d{1,2})", table[0][-1])
        if not clock:
            return None
        raw_date = clock[1].split("/")
        report_date = date(*map(int, raw_date)).isoformat() if len(raw_date[0]) == 4 else _roc_date(clock[1])
        if report_date < filing["date"]:
            return None
        kind = "stock" if table[1][2] == "股票名稱" else "bond"
        cells = [row[1:] for row in groups[0].extract()[2:-1]]
        total = _pdf_holding_number(table[-1][2])
    elif filing.get("manager_code") == "A00005" and table[1][:2] == ["持有名次", "資產組合名稱"]:
        if (not 4 <= len(table) <= 8 or "每月持有前五大投資資產" not in table[0][0]
                or f"月份:{period.year-1911}年{period:%m}月" not in table[0][0] or table[-1][0] != "合計"
                or table[1][-1] != "佔淨資產價值之比率(%)市值"):
            return None
        clock = re.search(r"(?<!\d)(\d{3}/\d\d/\d\d)(?!\d)", text)
        if not clock or (report_date := _roc_date(clock[1])) < filing["date"]:
            return None
        kind, cells, total = "portfolio_asset", groups[0].extract()[2:-1], _pdf_holding_number(table[-1][2])
    else:
        if (len(table) != 7 or table[0] != ["持股名次", "股票名稱", "佔淨資產(%)"]
                or table[-1][1].rstrip(":") != "合計" or f"日期:{period.year-1911}/{period:%m/%d}" not in text):
            return None
        kind = "stock"
        cells = groups[0].extract()[1:-1]
        total = _pdf_holding_number(table[-1][2])
    rows = []
    for rank, (printed_rank, name, weight) in enumerate(cells, 1):
        ratio = _pdf_holding_number(weight)
        if (str(printed_rank).strip() != str(rank) or not name or ratio is None or ratio < 0 or kind != "portfolio_asset" and ratio > 100
                or rows and ratio > rows[-1]["holding_weight_pct"]):
            raise ValueError("Unverified ranked holding")
        rows.append(dict(**filing, asset_type=kind, asset_name=" ".join(name.split()), quantity=None,
                         quantity_unit=None, market_value_twd_thousands=None, market_value_fund_currency_thousands=None,
                         holding_weight_pct=ratio, holding_rank=rank, holding_row=rank, source_page=1, source_page_row=rank,
                         source_report_date=report_date, source_coverage="reported_top_five_only",
                         source_read_method="mops_ranked_five_with_total_v1"))
    if total is None or abs(sum(row["holding_weight_pct"] for row in rows)-total) > Decimal(".030"):
        raise ValueError("Ranked holdings and printed subtotal differ")
    return rows


def _fubon_reviewed_scan(document, raw: bytes, filing: dict) -> list[dict]:
    digest, symbol, period, report_date, total_value, total_weight, values = FUBON_REVIEWED_SCANS[filing['filing_path']]
    if (hashlib.sha256(raw).hexdigest() != digest or document.page_count != 1
            or filing.get("fund_symbol") != symbol or filing.get("manager_code") != "A00010"
            or filing.get("date") != period or filing.get("market") != "twse"):
        raise ValueError("Unverified Fubon scan or period")
    # Numeric OCR was confirmed against the scanned cells. The source heading
    # uses a mixed shares/contracts unit and leaves two quantity cells blank.
    if sum(row[2] for row in values) != total_value or sum(Decimal(row[3]) for row in values) != Decimal(total_weight):
        raise ValueError("Reviewed scan does not reconcile to the original footer")
    return [dict(**filing, asset_type="portfolio_asset", asset_name=name, quantity=quantity,
                 quantity_unit=None, source_quantity_label="持有數量(股/口)", market_value_twd_thousands=Decimal(value),
                 market_value_fund_currency_thousands=None, holding_weight_pct=Decimal(weight), holding_row=index,
                 source_page=1, source_page_row=index, source_report_date=report_date,
                 source_read_method="fubon_scanned_cells_reviewed_v1",
                 source_identity_basis="pinned_mops_original_fund_code_and_quarter")
            for index, (name, quantity, value, weight) in enumerate(values, 1)]


def _sinopac_aligned_layout(document, filing: dict) -> list[dict] | None:
    """Read the four aligned cells in SinoPac reports with no ruled PDF table."""
    if filing.get("manager_code") != "A00025":
        return None
    first = document[0].get_text()
    legacy = "㯠寸嫱⇠㈽屯ᾉ妿偉ấ㚱旸℔⎠" in first
    if not legacy and "永豐證券投資信託股份有限公司" not in first:
        return None
    digit_decode = str.maketrans("123456789:", "0123456789")
    funds, dates, result = set(), set(), []
    period = filing["date"]
    for page in document:
        if page.get_images() or not 590 <= page.rect.width <= 600:
            raise ValueError("Unsupported SinoPac holdings layout")
        text = page.get_text()
        if legacy:
            funds.update(code.translate(digit_decode) + "B" for code in re.findall(r"ẋ嘇([1-9:]{4,7})B", text))
            # Some old PDFs map their title font one glyph ahead for digits.
            # Their English instrument names and numeric cells use a separate font.
            printed = re.findall(r"([1-9:]{4})⸜([1-9:]{1,2})㚰([1-9:]{1,2})㖍", text)
            dates.update(date(*(int(part.translate(digit_decode)) for part in fields)).isoformat() for fields in printed)
        else:
            funds.update(re.findall(r"代號\s*[:：]?\s*(00\d+[A-Z]?)(?![0-9A-Z])", text))
            printed = re.findall(r"(?m)^\s*(20\d\d)年\s*(\d{1,2})月\s*(\d{1,2})日\s*$", text)
            dates.update(date(*map(int, fields)).isoformat() for fields in printed)
        label, page_rows = None, 0
        for x0, _, x1, _, block, _, kind in page.get_text("blocks", sort=True):
            compact = re.sub(r"\s+", "", normalize("NFKC", block))
            if legacy and "㈽屯朊柵" in block and "Ỽ㶐屯䓊" in block:
                label = "持股量/投資面額" if "㊩偉慷" in block else "投資面額"
                continue
            if not legacy and "市值(新台幣千元)" in compact and "佔淨資產%" in compact:
                label = "持股量/投資面額" if "持股量/投資面額" in compact else "投資面額" if "投資面額" in compact else None
                continue
            if not label or kind != 0 or x0 > 80 or x1 < page.rect.width * 0.8:
                continue
            cells = block.strip().splitlines()
            if len(cells) == 5 and re.fullmatch(r"\(\d{6}\)", cells[1].strip()):
                cells = [" ".join(part.strip() for part in cells[:2]), *cells[2:]]
            if len(cells) != 4 or (legacy and not re.fullmatch(r"[\x20-\x7e]+", cells[0])):
                raise ValueError("Unsupported SinoPac holdings record geometry")
            name, quantity, value, weight = cells
            if name.strip() in {"合計", "總計", "小計"}:
                continue
            amount, market_value, ratio = map(_pdf_holding_number, (quantity, value, weight))
            if market_value is None or ratio is None:
                raise ValueError("SinoPac holdings layout omitted a value or ratio")
            page_rows += 1
            result.append(dict(**filing, asset_type="portfolio_asset", asset_name=name.strip(),
                               quantity=amount, quantity_unit="face_value_as_reported" if label == "投資面額" else None,
                               source_quantity_label=label, market_value_twd_thousands=market_value,
                               market_value_fund_currency_thousands=None, holding_weight_pct=ratio,
                               holding_row=len(result) + 1, source_page=page.number + 1, source_page_row=page_rows,
                               source_portfolio_date=period, source_report_date=None,
                               source_read_method="sinopac_aligned_cells_v2"))
        if not page_rows:
            raise ValueError(f"Unsupported SinoPac holdings layout page {page.number + 1}")
    if funds != {filing["fund_symbol"]} or dates != {period}:
        raise ValueError(f"SinoPac holdings layout fund or date differs: {sorted(funds)}, {sorted(dates)}")
    return result


def _sinopac_embedded_font_holdings(document, filing: dict) -> list[dict] | None:
    """Recover a missing PDF ToUnicode map from this filing's own TrueType font."""
    import fitz
    from fontTools.ttLib import TTFont

    fonts = {font[:6] for page in document for font in page.get_fonts()}
    candidates = [ref for ref, ext, kind, name, _, encoding in fonts
                  if (ext, kind, name.split("+")[-1], encoding) == ("ttf", "Type0", "MingLiU", "Identity-H")]
    if len(candidates) != 1 or any(name.split("+")[-1] != "MingLiU" for _, _, _, name, _, _ in fonts):
        return None
    ref = candidates[0]
    if document.xref_get_key(ref, "ToUnicode")[0] != "null":
        return None
    descendant = re.fullmatch(r"\[\s*(\d+) 0 R\s*\]", document.xref_get_key(ref, "DescendantFonts")[1])
    if not descendant:
        return None
    cid_font = int(descendant[1])
    if (document.xref_get_key(cid_font, "Subtype") != ("name", "/CIDFontType2")
            or document.xref_get_key(cid_font, "CIDToGIDMap") not in {("null", "null"), ("name", "/Identity")}):
        return None
    missing = {glyph for page in document for span in page.get_texttrace()
               for code, glyph, *_ in span["chars"] if code == 0xfffd}
    if not missing:
        return None
    with TTFont(io.BytesIO(document.extract_font(ref)[-1]), lazy=True) as font:
        mapping = {}
        for code, name in (font.getBestCmap() or {}).items():
            glyph = font.getGlyphID(name)
            if glyph in missing:
                if glyph in mapping:
                    raise ValueError("Ambiguous SinoPac embedded glyph")
                mapping[glyph] = chr(code).encode("utf-16-be").hex()
    if mapping.keys() != missing:
        raise ValueError("Incomplete SinoPac embedded character map")
    cmap = ["/CIDInit /ProcSet findresource begin 12 dict begin begincmap",
            "/CIDSystemInfo << /Registry (Adobe) /Ordering (UCS) /Supplement 0 >> def",
            "/CMapName /EmbeddedHoldings def /CMapType 2 def",
            "1 begincodespacerange <0000> <FFFF> endcodespacerange"]
    pairs = [f"<{glyph:04x}> <{value}>" for glyph, value in sorted(mapping.items())]
    for offset in range(0, len(pairs), 100):
        chunk = pairs[offset:offset + 100]
        cmap.extend([f"{len(chunk)} beginbfchar", *chunk, "endbfchar"])
    cmap.append("endcmap CMapName currentdict /CMap defineresource pop end end")
    # The caller opened a private in-memory copy of the immutable source bytes.
    cmap_ref = document.get_new_xref()
    document.update_object(cmap_ref, "<<>>")
    document.update_stream(cmap_ref, "\n".join(cmap).encode("ascii"))
    document.xref_set_key(ref, "ToUnicode", f"{cmap_ref} 0 R")
    with fitz.open(stream=document.tobytes(), filetype="pdf") as decoded:
        rows = _sinopac_aligned_layout(decoded, filing)
        if not rows:
            raise ValueError("SinoPac decoded report has no identifiable holdings")
        weights = [(page.number + 1, Decimal(word[4]))
                   for page in decoded for word in page.get_text("words", sort=True)
                   if word[0] > 450 and re.fullmatch(r"-?\d+\.\d+", word[4])]
        if weights != [(row["source_page"], row["holding_weight_pct"]) for row in rows]:
            raise ValueError("SinoPac positions differ from the independent printed weight column")
    return [dict(row, source_read_method="sinopac_embedded_font_aligned_cells_v1") for row in rows]


def cathay_00658l_half_year_positions(raw: bytes, filing: dict) -> list[dict]:
    """Use reviewed columns of the exchange-filed 00658L half-year statement."""
    if (hashlib.sha256(raw).hexdigest() != CATHAY_HALF_YEAR_SHA256
            or filing.get("filing_path") != CATHAY_HALF_YEAR_FILING_PATH
            or filing.get("fund_symbol") != "00658L" or filing.get("date") != "2018-06-30"
            or filing.get("manager_code") != "A00037" or filing.get("market") != "twse"):
        raise ValueError("Unverified 00658L official half-year document or scope")

    # The 107 column of rotated PDF page 24 spells the code 0657 next to
    # 國泰日經225. The exchange's June 2018 quotations establish 00657 and
    # the quarter's final closing price. The attached valuation policy on
    # page 27 values listed units at the exchange close.
    valuation, close = 20_982_500, Decimal("27.25")
    units = Decimal(valuation) / close
    if units != units.to_integral_value() or units != 770_000:
        raise ValueError("00658L fund position does not reconcile to the TWSE close and comparative unit evidence")
    units = units.to_integral_value()
    if valuation + 25_168_130 + 126_910_428 - 811_965 - 258_266 != 171_990_827:
        raise ValueError("00658L page 24 positions do not reconcile to the printed net assets")
    common = dict(**filing, source_report_date="2018-08-13",
                  source_report_published_at_taipei="2018-08-13T16:15:12+08:00",
                  source_portfolio_date="2018-06-30",
                  source_read_method="twse_reviewed_half_year_scan_v2",
                  source_identity_basis="twse_fund_report_subfund_title_and_balance_date",
                  source_coverage=CATHAY_HALF_YEAR_COMPLETE_COVERAGE)
    rows = [dict(asset_type="etf", source_asset_type="指數股票型基金受益憑證",
                 asset_market="twse", asset_symbol="00657", source_asset_symbol="0657", asset_name="國泰日經225",
                 quantity=units, quantity_unit="fund_units", source_quantity_is_derived=True,
                 source_quantity_basis="exchange_close_market_value_2019_comparative_units_crosscheck",
                 source_quantity_price_twd=close, source_quantity_price_date="2018-06-29",
                 source_quantity_price_url=CATHAY_00657_CLOSE_SOURCE,
                 market_value_twd_thousands=Decimal(valuation)/1000, source_issued_units_share_pct=Decimal("15.83"),
                 holding_weight_pct=Decimal("12.2"), source_page=24, source_page_row=1)]
    deposits = (("TWD", "新台幣", "10576875", 10576875), ("JPY", "日圓", "47911912", 13207829),
                ("USD", "美金", "45374.59", 1383426))
    for row, (currency, label, original, equivalent) in enumerate(deposits, 1):
        rows.append(dict(asset_type="bank_deposit", source_asset_type="銀行存款", asset_name=f"活期存款 {label}",
                         quantity=Decimal(original), quantity_unit="currency_units", source_quantity_label="原幣金額",
                         source_currency=currency, market_value_twd_thousands=Decimal(equivalent) / 1000,
                         source_valuation_label="約當新台幣金額", source_page=29, source_page_row=row))
    futures = ((30, 93489006, 91963178), (45, 140077481, 137944768), (30, 93384252, 91963178))
    for row, (contracts, notional, fair_value) in enumerate(futures, 1):
        rows.append(dict(asset_type="future", source_asset_type="期貨契約", asset_name="NIKKEI 225",
                         quantity=Decimal(contracts), quantity_unit="contracts", source_quantity_label="契約數",
                         source_position_side="買方", source_notional_twd=notional,
                         source_fair_value_twd=fair_value, source_page=30, source_page_row=row))
    rows.append(dict(asset_type="fx_forward", source_asset_type="換匯及遠期外匯合約",
                     asset_name="賣出 JPY／買入 NTD", source_sell_currency="JPY", source_sell_amount=219000000,
                     source_buy_currency="TWD", source_buy_amount=59568000, source_maturity_date="2018-07-31",
                     source_fair_value_twd=-811965, market_value_twd_thousands=Decimal("-811.965"),
                     holding_weight_pct=Decimal("-0.5"), source_page=31, source_page_row=1))
    rows.extend((dict(asset_type="futures_margin", asset_name="期貨交易保證金",
                      market_value_twd_thousands=Decimal("126910.428"), holding_weight_pct=Decimal("73.8"),
                      source_page=24, source_page_row=3),
                 dict(asset_type="other_net_assets", asset_name="其他資產減負債後淨額",
                      market_value_twd_thousands=Decimal("-258.266"), holding_weight_pct=Decimal("-0.1"),
                      source_page=24, source_page_row=5)))
    return [dict(**common, quantity=None, quantity_unit=None, source_quantity_label=None,
                 market_value_twd_thousands=None, market_value_fund_currency_thousands=None, holding_weight_pct=None)
            | row | {"holding_row": number} for number, row in enumerate(rows, 1)]


def _cathay_emerging_report(document, raw, filing):
    if ((filing["fund_symbol"], filing["date"], filing["manager_code"], filing["market"]) !=
            ("00736", "2023-12-31", "A00037", "twse") or document.page_count != 8
            or hashlib.sha256(raw).hexdigest() != "1f608639562251511b41cb335ff18b38ff302e744183166e75faac9b8d356898"):
        raise ValueError("Cathay emerging-market fund disclosure identity differs")
    page = document[1]
    text = re.sub(r"\s+", "", normalize("NFKC", page.get_text()))
    if not all(v in text for v in ("國泰富時新興市場基金", "民國112年12月31日", "投資金額占基金淨值1%以上者")):
        raise ValueError("Cathay investment schedule period or disclosure threshold differs")
    extracted = page.find_tables().tables[0].extract()
    header = ["".join((v or "").split()) for v in extracted[0]]
    if len(extracted) != 6 or header[:9] != ["標的別", "標的名稱", "幣別", "股數/面額", "", "每股市價/每佰元市價(原幣/元)",
                                            "投資金額(新台幣佰萬元)", "投資比例(%)", "證券交易市場"]:
        raise ValueError("Cathay stock disclosure columns differ")
    rows = []
    for rank, cell in enumerate(extracted[1:], 1):
        if cell[0] != "股票" or cell[4] != "仟股" or not cell[1]:
            raise ValueError("Unexpected instrument or units in Cathay above-threshold schedule")
        rows.append(dict(**filing, holding_row=rank, asset_type="stock", asset_name=cell[1], quantity=Decimal(cell[3])*1000,
                         quantity_unit="shares", source_quantity_label="仟股", source_quote_currency=cell[2],
                         source_unit_price=Decimal(cell[5].replace(",", "")), market_value_twd_thousands=Decimal(cell[6])*1000,
                         market_value_fund_currency_thousands=None, holding_weight_pct=Decimal(cell[7]), source_market=cell[8],
                         source_portfolio_date=filing["date"], source_report_date=None, source_page=2, source_page_row=rank,
                         source_read_method="mops_fund_report_threshold_table_v1", source_coverage="holdings_at_least_one_percent"))
    if sum(r["market_value_twd_thousands"] for r in rows) != 19120:
        raise ValueError("Cathay disclosed TWD investment values differ from the reviewed source")
    return rows


def reviewed_exchange_statements() -> dict:
    path = Path(__file__).resolve().parents[1] / "configs/tw_etf_exchange_statement_positions.json"
    return json.loads(path.read_bytes())


def reviewed_exchange_statement_positions(raw: bytes, filing: dict) -> list[dict]:
    report = reviewed_exchange_statements()[filing["filing_path"]]
    if (any(filing.get(field) != report[field] for field in ("manager_code", "fund_symbol", "market", "date"))
            or hashlib.sha256(raw).hexdigest() != report["sha256"]
            or sum(row[2] for row in report["balances"]) != report["nav_twd"]):
        raise ValueError("Exchange financial statement fund, period, bytes or balance-sheet reconciliation differs")
    common = {**filing, "source_report_date": report["published_at"][:10],
              "source_report_published_at_taipei": report["published_at"], "source_portfolio_date": report["date"],
              "source_read_method": "twse_reviewed_financial_scan_v1", "source_coverage": "instrument_values_and_aggregate_balances",
              "market_value_fund_currency_thousands": None}
    rows = []
    for number, (kind, label, value, weight) in enumerate(report["balances"], 1):
        detail = report.get("balance_details", {}).get(str(number), {})
        if detail.keys() - {"asset_symbol", "source_pct_of_issued_units", "source_sell_currency", "source_sell_amount",
                            "source_buy_currency", "source_buy_amount", "source_maturity_date", "source_maturity_range_start", "source_maturity_range_end"}:
            raise ValueError("Unrecognized exchange statement asset detail")
        rows.append(dict(**common, asset_type=kind, asset_name=label, source_value_twd=value,
                         quantity=None, quantity_unit=None, market_value_twd_thousands=Decimal(value)/1000,
                         holding_weight_pct=Decimal(weight) if weight is not None else None,
                         source_page=report["balance_page"], source_page_row=number, **detail))
    for number, (name, side, qty, margin, nominal, fair, profit) in enumerate(report["futures"], 1):
        rows.append(dict(**common, asset_type="future", asset_name=name, quantity=qty, quantity_unit="contracts",
                         source_position_side=side, source_original_margin_twd=margin, source_notional_twd=nominal,
                         source_fair_value_twd=fair, source_unrealized_pnl_twd=profit, market_value_twd_thousands=None,
                         holding_weight_pct=None, source_page=report["futures_page"], source_page_row=number))
    return [dict(row, holding_row=n) for n, row in enumerate(rows, 1)]


def cathay_reviewed_annual_positions(raw: bytes, filing: dict) -> list[dict]:
    """Read the current-period columns from reviewed exchange-filed financial statements."""
    report = CATHAY_ANNUAL_REPORTS.get(filing.get("filing_path"))
    if not report:
        raise ValueError("No reviewed Cathay annual report for this filing")
    _, digest, symbol, as_of, published = report
    if (hashlib.sha256(raw).hexdigest() != digest or filing["fund_symbol"] != symbol or filing["date"] != as_of
            or filing.get("manager_code") != "A00037" or filing.get("market") != "twse"):
        raise ValueError("Cathay annual report identity or period differs")
    if symbol in {"00636", "00770"}:
        if symbol == "00770":
            name = "tw_etf_cathay_00770_2022q4_equity_scan.csv"
            cell_digest = "a7392f7fce89627123264769d2c2574cdc1bec90b674ccc9909dc1572e8a03ae"
            page_counts, total_stock, nav = {7: 40, 8: 41, 9: 29}, 147033203, 160686285
            balance_page = 9
            balances = (("bank_deposit_aggregate", "銀行存款", 10149134, "6.32"),
                        ("other_net_assets", "其他資產減負債後之淨額", 3503948, "2.18"))
        else:
            name = "tw_etf_cathay_00636_financial_positions.csv"
            cell_digest = "0a4fd1e86b7e36e9dfe8fe484cd530eb5d53545832afea5f422e8cb993f47496"
            if as_of == "2017-06-30":
                page_counts, total_stock, nav = {4: 14, 5: 23, 6: 13}, 4171542510, 4559678331
                balance_page = 6
                balances = (("bank_deposit_aggregate", "銀行活期存款", 240514086, "5.3"),
                            ("futures_margin", "期貨交易保證金", 145558979, "3.2"),
                            ("other_net_assets", "其他資產減負債後之淨額", 2062756, None))
            elif as_of == "2024-12-31":
                page_counts, total_stock, nav = {6: 23, 7: 24}, 4577412580, 4725554516
                balance_page = 8
                balances = (("bank_deposit_aggregate", "銀行存款", 178689539, "3.8"),
                            ("futures_margin", "期貨交易保證金", 83964872, "1.8"),
                            ("other_net_assets", "其他資產減負債後之淨額", -114512475, "-2.4"))
            else:
                raise ValueError("No reviewed 00636 financial statement for this reporting date")
        cells = (Path(__file__).resolve().parents[1] / "configs" / name).read_bytes()
        if hashlib.sha256(cells).hexdigest() != cell_digest:
            raise ValueError("Cathay reviewed equity schedule changed")
        common = dict(**filing, source_report_date=published[:10], source_report_published_at_taipei=published,
                      source_portfolio_date=as_of, source_read_method="twse_reviewed_annual_scan_v1",
                      source_coverage=("reviewed_instrument_values_and_weights" if as_of == "2017-06-30"
                                       else "audited_instrument_values_and_weights"),
                      quantity=None, quantity_unit=None, market_value_fund_currency_thousands=None)
        rows, pages = [], Counter()
        for cell in csv.DictReader(io.StringIO(cells.decode("utf-8"))):
            if cell.get("date", as_of) != as_of:
                continue
            page, value = int(cell["page"]), int(cell["market_value_twd"])
            pages[page] += 1
            source_row = pages[page]
            if as_of == "2017-06-30" and page == 4:
                source_row = (1, 4, 6, 7, 8, 9, 10, 12, 13, 14, 16, 19, 20, 21)[source_row-1]
            if as_of == "2017-06-30" and page == 5:
                source_row += (source_row >= 11) + (source_row >= 13)
            rows.append(dict(**common, asset_type="stock", asset_name=cell["printed_name"], source_value_twd=value,
                             market_value_twd_thousands=Decimal(value)/1000, holding_weight_pct=Decimal(cell["nav_pct"]),
                             source_page=page, source_page_row=source_row))
        if (pages != page_counts or len({r["asset_name"] for r in rows}) != sum(page_counts.values())
                or sum(r["source_value_twd"] for r in rows) != total_stock
                or total_stock + sum(item[2] for item in balances) != nav):
            raise ValueError("Cathay stocks and balance sheet do not reconcile to NAV")
        for number, (kind, name, value, weight) in enumerate(balances, 1):
            rows.append(dict(**common, asset_type=kind, asset_name=name, source_value_twd=value,
                             market_value_twd_thousands=Decimal(value)/1000, holding_weight_pct=Decimal(weight) if weight else None,
                             source_page=balance_page, source_page_row=(3 if as_of == "2024-12-31" else pages[balance_page])+number))
        if symbol == "00770":
            future_page, future_name = 17, "小型那斯達克100指數"
            futures = [(2, 14541258, 13547668, -993590)]
        elif as_of == "2017-06-30":
            future_page, future_name = 13, "SGX FTSE CHIN"
            futures = [(113, 39150780, 39055572, None), (152, 52663064, 52534928, None), (850, 294529890, 293780847, None)]
        else:
            future_page, future_name = 15, "SGX FTSE CHIN"
            futures = [(55, 24508905, 24281232, -227673), (88, 39214563, 38849972, -364591),
                       (93, 41443063, 41057357, -385706), (99, 44115761, 43706218, -409543)]
        for i, (quantity, notional, fair, pnl) in enumerate(futures, 1):
            rows.append({**common, "asset_type": "future", "asset_name": future_name, "quantity": quantity,
                         "quantity_unit": "contracts", "source_position_side": "買方",
                         "source_original_margin_twd": 1068105 if symbol == "00770" else None, "source_notional_twd": notional,
                         "source_fair_value_twd": fair, "source_unrealized_pnl_twd": pnl, "market_value_twd_thousands": None,
                         "holding_weight_pct": None, "source_page": future_page, "source_page_row": i})
        return [dict(row, holding_row=i) for i, row in enumerate(rows, 1)]
    if symbol == "00669R":
        balances = (("repo_aggregate", "附買回債券", 480000000, "60.05"),
                    ("bank_deposit_aggregate", "銀行存款", 81315722, "10.17"))
        asset_page, future_page = 21, 29
        future = ("MINI DJ", "賣方", 224, 44023479, 805577503, None, 12613280)
    elif symbol == "00663L":
        balances = (("bank_deposit_aggregate", "銀行存款", 248212348, "63.18"),)
        asset_page, future_page = 6, 12
        future = ("TX 臺指期貨", "買方", 220, 36740000, 779120400, 786280000, 7159600)
    else:
        raise ValueError("Cathay report has no reviewed position schedule for this fund and period")
    common = dict(**filing, source_report_date=published[:10], source_report_published_at_taipei=published,
                  source_portfolio_date=as_of, source_read_method="twse_reviewed_annual_scan_v1",
                  source_identity_basis="twse_fund_report_subfund_title_and_balance_date",
                  source_coverage="audited_futures_and_asset_aggregates",
                  market_value_fund_currency_thousands=None)
    rows = [dict(**common, asset_type=kind, asset_name=name, quantity=None, quantity_unit=None,
                 market_value_twd_thousands=Decimal(value) / 1000, holding_weight_pct=Decimal(weight),
                 source_page=asset_page, source_page_row=number, holding_row=number)
            for number, (kind, name, value, weight) in enumerate(balances, 1)]
    name, side, quantity, margin, notional, fair_value, pnl = future
    rows.append(dict(**common, asset_type="future", source_asset_type="期貨契約", asset_name=name,
                     quantity=Decimal(quantity), quantity_unit="contracts", source_quantity_label="契約數",
                     market_value_twd_thousands=None, holding_weight_pct=None, source_position_side=side,
                     source_original_margin_twd=margin, source_notional_twd=notional, source_fair_value_twd=fair_value,
                     source_unrealized_pnl_twd=pnl, source_page=future_page, source_page_row=1, holding_row=len(rows) + 1))
    return rows


def _kgi_008201_weights(document, filing: dict) -> list[dict]:
    """Read the stock side of KGI's two independent tables, including continuation pages."""
    period = date.fromisoformat(filing["date"])
    title = re.sub(r"\s+", "", normalize("NFKC", document[0].get_text()))
    if (f"申報日期:{period.year}第{(period.month - 1)//3 + 1}季" not in title
            or not re.search(r"公司代號:C?A00041公司名稱:凱基投信", title) or "ETF名稱:標智上證50" not in title
            or not filing["fund_name"].startswith("標智上證50中國指數基金")):
        raise ValueError("KGI ETF reporting period or printed fund name differs")
    heading = ["股票種類", "股票名稱", "持股比率(%)", "產業類別", "持股比率(%)"]
    holdings = []
    names = set()
    for page in document:
        observed_rows = normalize("NFKC", page.get_text()).count("中國A股")
        stock_rows = 0
        for table in page.find_tables().tables:
            cells = [[normalize("NFKC", _must_text(cell)) for cell in row] for row in table.extract()]
            labeled = bool(cells and [re.sub(r"\s+", "", cell) for cell in cells[0]] == heading)
            if not cells or not (labeled or page.number and len(cells[0]) in {3, 5}):
                continue
            for row in cells[int(labeled):]:
                if not any(row[:3]):
                    continue
                kind, name, stated_weight = row[:3]
                weight = _percent(stated_weight)
                if kind != "中國A股" or not name or name in names or not 0 <= weight <= 100:
                    raise ValueError("Invalid or duplicate KGI stock entry")
                names.add(name)
                stock_rows += 1
                holdings.append(dict(**filing, asset_type="stock", source_asset_type=kind,
                    asset_name=name, quantity=None, quantity_unit=None, source_quantity_label=None,
                    market_value_twd_thousands=None, market_value_fund_currency_thousands=None,
                    holding_weight_pct=weight, holding_row=len(holdings)+1, source_page=page.number+1,
                    source_page_row=stock_rows, source_report_date=None,
                    source_identity_basis="exact_printed_fund_title_and_quarter",
                    source_read_method="kgi_independent_stock_and_sector_columns_v1"))
        if not stock_rows or stock_rows != observed_rows:
            raise ValueError("KGI PDF stock row count does not reconcile to the page")
    return holdings


def _fuhwa_aligned_rows(page, header):
    """Read glyph rows from the issuer's ruled table, including its broken last edge."""
    rows = {}
    for block in page.get_text("dict", flags=1 | 2)['blocks']:
        for line in block.get('lines', ()):
            x, y, _, _ = line['bbox']
            cell = _must_text(normalize("NFKC", "".join(span['text'] for span in line['spans'])))
            if cell:
                rows.setdefault(round(y), []).append((x, cell))
    context = None
    edges = ()
    output = []
    total = None
    for y, cells in sorted(rows.items()):
        cells.sort()
        values = [value for _, value in cells]
        normalized = [re.sub(r"\s+", "", value) for value in values]
        if context is None:
            context = header(normalized, False)
            if context:
                edges = tuple((left[0]+right[0])/2 for left, right in zip(cells, cells[1:]))
            continue
        if normalized[0] in {'合計', '小計', '總計'}:
            if normalized[0] != '合計' or total is not None or len(values) != 2 or cells[-1][0] <= edges[-1]:
                raise ValueError("Unexpected Fuhwa holdings footer")
            total = _pdf_holding_number(values[1])
            continue
        if total is not None:
            raise ValueError("Unexpected data below the Fuhwa holdings total")
        fields = ["", "", "", ""]
        for x, value in cells:
            column = sum(x >= edge for edge in edges)
            if fields[column]:
                raise ValueError("Two distinct Fuhwa glyph cells share one holdings column")
            fields[column] = value
        if not fields[0] or not fields[-1] or not any(fields[1:3]):
            raise ValueError("Fuhwa holdings row is missing a printed field")
        output.append(fields)
    if context is None:
        return None
    return output, context, total


def _taishin_raster_header_holdings(document, filing: dict) -> list[dict] | None:
    """Validate the image-only header and read the vector holding cells unchanged."""
    import fitz
    import numpy as np

    from downloader.tw_etf_offshore_ocr import _ocr

    first = document[0]
    if (not first.get_images() or not re.match(r"頁次[：:]\s*1\s*/", first.get_text())
            or not 840 <= first.rect.width <= 844 or not 593 <= first.rect.height <= 597):
        return None

    def render(page, box, dpi=246):
        x0, y0, x1, y1 = box
        clip = fitz.Rect(x0 * page.rect.width, y0 * page.rect.height, x1 * page.rect.width, y1 * page.rect.height)
        return page.get_pixmap(dpi=dpi, clip=clip, colorspace=fitz.csGRAY)

    def read_header(box, dpi, psm, *, digits=False):
        pix = render(first, box, dpi)
        pixels = np.frombuffer(pix.samples, dtype=np.uint8).reshape(pix.height, pix.width)
        text = _ocr(pixels, language="eng" if digits else "chi_tra+eng", psm=psm,
                    whitelist="0123456789/" if digits else "")
        return re.sub(r"\s+", "", normalize("NFKC", text))

    boxes = ((.035, .055, .78, .23), (.765, .14, .96, .23), (.041, .25, .96, .283))
    rendered_header = [hashlib.sha256(render(first, box).samples).hexdigest() for box in boxes]
    # The reviewed header images bind the quantity, valuation and weight columns.
    stock = rendered_header[-1] == "b15674aaaef6318a5269cd165de94e1ea7955c5a917f97edf25c2d51207901d0"
    if not stock and rendered_header[-1] != "2b97b44f58699412a52351e162bff5ad2b11106bc16108b14746f43974552386":
        return None
    precise = read_header(boxes[0], 246, 6) + read_header(boxes[1], 246, 6)
    independent = read_header((.04, .052, .94, .235), 290, 11)
    period = date.fromisoformat(filing["date"])
    expected_code = [filing["fund_symbol"]]
    expected_quarter = [(str(period.year - 1911), str((period.month - 1)//3 + 1))]
    heading = "持股明細表" if stock else "每季投資資產內容及比率"
    for candidate in (precise, independent):
        if (heading not in candidate or "公司代號:A0047" not in candidate
                or re.findall(r"\(代號:(00[0-9A-Z]{2,10})\)", candidate) != expected_code):
            raise ValueError("Taishin raster heading fund differs between readings")
    portfolio_date = report_date = None
    if stock:
        # Crop out 日期 so the second render cannot mistake its glyphs for digits.
        date_cells = [read_header((left, .157, .908, .197), dpi, 7, digits=True)
                      for left, dpi in ((.822, 240), (.825, 290))]
        date_text = f"{period.year - 1911}/{period:%m/%d}"
        if date_cells != [date_text, date_text] or not all("計價幣:TWD" in c for c in (precise, independent)):
            raise ValueError("Taishin raster stock date or reported currency differs")
        portfolio_date = period.isoformat()
    else:
        def quarter(text):
            return re.findall(r"季別:(\d{2,3})年第([1-4])[季李]", text)

        if not all(quarter(c) == expected_quarter for c in (precise, independent)):
            quarter_box = (.776, .142, .936, .214)
            if not all(quarter(read_header(quarter_box, dpi, 7)) == expected_quarter for dpi in (218, 280)):
                raise ValueError("Taishin raster heading quarter differs between readings")
        declarations = [re.findall(r"申報日:(\d{2,3}/\d{1,2}/\d{1,2})", c) for c in (precise, independent)]
        printed = declarations[0]
        if len(printed) == 1 and printed == declarations[1] and _roc_date(printed[0]) >= filing["date"]:
            report_date = _roc_date(printed[0])

    holdings = []
    for page in document:
        page_text = normalize("NFKC", page.get_text()).splitlines()
        if (not page_text or re.fullmatch(rf"頁次:\s*{page.number + 1}\s*/\s*{document.page_count}", page_text[0]) is None
                or (page.number and [hashlib.sha256(render(page, box).samples).hexdigest() for box in boxes] != rendered_header)):
            raise ValueError("Taishin raster holding pages changed header or page sequence")
        tables = page.find_tables().tables
        if not tables and not page_text[1:] and page.number == document.page_count - 1:
            continue
        expected_top = 157 if stock else 147
        if len(tables) != 1 or tables[0].col_count != 4 or abs(tables[0].bbox[1] - expected_top) > 5:
            raise ValueError("Taishin raster holdings grid is incomplete")
        grid = tables[0].extract()
        if any(_must_text(cell) for cell in grid[0]):
            raise ValueError("Taishin raster holdings have unexpected vector labels in the header")
        cells = [tuple(_must_text(cell) for cell in row) for row in grid[1:] if any(_must_text(cell) for cell in row)]
        vector = Counter(" ".join(page_text[1:]).split())
        grid_tokens = Counter(normalize("NFKC", " ".join(cell for row in cells for cell in row)).split())
        if not cells or vector != grid_tokens:
            raise ValueError("Taishin raster grid does not cover every vector holding word")
        for row, (name, quantity, value, weight) in enumerate(cells, 1):
            amount, valuation, ratio = map(_pdf_holding_number, (quantity, value, weight))
            if not name or valuation is None or ratio is None or (amount is None and name != "現金"):
                raise ValueError("Taishin raster holdings dropped an essential source cell")
            kind = "stock" if stock else "cash" if name == "現金" else "portfolio_asset"
            holdings.append(dict(**filing, asset_type=kind, asset_name=name, quantity=amount,
                                 quantity_unit="shares" if stock else None,
                                 source_quantity_label="持股量(股)" if stock else "持有數量(股/面額/口)",
                                 market_value_twd_thousands=valuation if stock else None,
                                 market_value_fund_currency_thousands=None if stock else valuation,
                                 holding_weight_pct=ratio, holding_row=len(holdings) + 1, source_page=page.number + 1,
                                 source_page_row=row, source_report_date=report_date, source_portfolio_date=portfolio_date,
                                 source_read_method="taishin_raster_header_and_complete_vector_grid_v1",
                                 source_identity_basis="independent_header_ocr_and_exact_page_sequence"))
    return holdings


def _ctbc_scan_rows(page, filing: dict, portfolio_days: set[str], dpi: int):
    import fitz
    import numpy as np

    from downloader.tw_etf_offshore_ocr import _ocr

    raster = page.get_pixmap(dpi=dpi, colorspace=fitz.csGRAY)
    image = np.frombuffer(raster.samples, dtype=np.uint8).reshape(raster.height, raster.width)
    words = csv.DictReader(io.StringIO(_ocr(image, language="chi_tra+eng", psm=6, tsv=True)), delimiter="\t")
    lines = {}
    for word in words:
        if word['text'].strip():
            line = (word['block_num'], word['par_num'], word['line_num'])
            lines.setdefault(line, []).append((int(word['left']), normalize('NFKC', word['text'])))
    compact = ''.join(text for line in lines.values() for _, text in sorted(line))
    codes = set(re.findall(r"證券代碼:(00[0-9A-Z]{2,10})(?![0-9A-Z])", compact))
    dates = {_roc_date(value.replace('-', '/')) for value in re.findall(r"資料日期:(\d{2,3}-\d{2}-\d{2})", compact)}
    if not dates and codes == {filing['fund_symbol']}:
        h, w = image.shape
        # The older landscape form prints the portfolio date between its
        # code and FX fields. OCR that cell without neighbouring columns.
        date_cell = image[round(.10*h):round(.25*h), round(.35*w):round(.74*w)]
        label = re.sub(r"\s+", "", normalize('NFKC', _ocr(date_cell, language="chi_tra+eng", psm=6)))
        dates = {_roc_date(value.replace('-', '/')) for value in re.findall(r"資料日期:(\d{2,3}-\d{2}-\d{2})", label)}
    if ("中國信託證券投資信託股份有限公司" not in compact or codes != {filing['fund_symbol']}
            or len(dates) != 1 or not dates <= portfolio_days):
        raise ValueError("CTBC scan fund or printed portfolio date differs")
    expected = ["債券名稱", "持債面額", "市值(新台幣千元)", "持債比率(%)"]
    heading_seen = False
    rows = []
    total = None
    for line in lines.values():
        columns = [[], [], [], []]
        for x, text in sorted(line):
            if text not in {'|', '｜'}:
                col = sum((x-12)/raster.width >= edge for edge in (.40, .61, .81))
                columns[col].append(text)
        if not heading_seen:
            heading_seen = [''.join(cell) for cell in columns] == expected
            continue
        if not any(columns):
            continue
        if not all(columns) or total is not None:
            raise ValueError("CTBC scan did not separate all four columns")
        name = ' '.join(columns[0])
        cleaned = [''.join(cell) for cell in columns[1:]]
        # A percentage has no thousands separator. The alternate render and
        # printed column totals must independently agree with the decimal.
        cleaned[-1] = cleaned[-1].replace(',', '.')
        parsed = tuple(_pdf_holding_number(value) for value in cleaned)
        if None in parsed or not name:
            raise ValueError("CTBC scan has an unresolved holding number")
        if ''.join(columns[0]).rstrip(":") == "合計":
            total = parsed
        else:
            bond = re.sub(r"(?<=\d)\.\s+(?=\d)", ".", name)
            rows.append((bond, *parsed))
    if not heading_seen or not (rows or total):
        raise ValueError("CTBC scan did not validate all holdings lines")
    return next(iter(dates)), rows, total


def _ctbc_grid_rows(page, filing: dict, portfolio_days: set[str], dpi: int, *, reviewed_page: dict | None = None):
    """Read the ruled layout by cell, with a separately checked page header."""
    import fitz
    import numpy as np

    from downloader.tw_etf_offshore_ocr import _line_centers, _ocr, _ocr_column

    raster = page.get_pixmap(dpi=dpi, colorspace=fitz.csGRAY)
    image = np.frombuffer(raster.samples, dtype=np.uint8).reshape(raster.height, raster.width)
    height, width = image.shape
    if reviewed_page is not None:
        # The caller matched the entire original PDF, printed date, issuer,
        # fund and page order to a visual review of every page header.
        observed = filing["date"]
    else:
        header = normalize("NFKC", _ocr(image[:round(.25 * height)], language="chi_tra+eng", psm=11))
        compact = re.sub(r"\s+", "", header)
        codes = set(re.findall(r"(?m)^(?:證券代碼\s*:?\s*)?(00[0-9A-Z]{2,10})\s*$", header))
        dates = {_roc_date(value.replace("-", "/"))
                 for value in re.findall(r"資料日期:?(\d{2,3}-\d{2}-\d{2})", compact)}
        if ("中國信託證券投資信託股份有限公司" not in compact or "持債明細表" not in compact
                or codes != {filing["fund_symbol"]} or len(dates) != 1 or not dates <= portfolio_days):
            raise ValueError("CTBC grid fund or printed portfolio date differs")
        observed = dates.pop()

    # Anti-aliased lines can be much lighter than the digits. Measure long
    # segments to find the cells without relying on OCR word coordinates.
    grid_ink = image < 248
    ys = _line_centers(grid_ink.mean(axis=1) > .68)
    if len(ys) < 3 or not .21 * height < ys[0] < .28 * height:
        raise ValueError("CTBC ruled rows are incomplete")
    body_heights = np.diff(ys)[1:]
    row_height = float(np.median(body_heights))
    if not .02 * height < row_height < .065 * height or np.any(abs(body_heights - row_height) > .15 * row_height):
        raise ValueError("CTBC ruled row spacing is discontinuous")
    bounds = np.flatnonzero(grid_ink[ys].mean(axis=0) > .7)
    if not len(bounds) or bounds[-1] - bounds[0] < .8 * width:
        raise ValueError("CTBC ruled grid boundaries are incomplete")
    left, right = map(int, (bounds[0], bounds[-1]))
    interior = _line_centers(grid_ink[ys[0]+6:ys[-1]-6].mean(axis=0) > .76)
    xs = [left, *(x for x in interior if left+.01*width < x < right-.01*width), right]
    if len(xs) != 5 or min(np.diff(xs)) < .13 * width:
        raise ValueError("CTBC ruled grid has a different column layout")
    padding = max(4, round(height / 350))
    footer_top = ys[-1] + padding
    footer_seen = np.count_nonzero(image[footer_top:, left:right] < 170) > 20
    columns = []
    expected = ("債券名稱", "持債面額", "市值(新台幣千元)", "持債比率(%)")
    for index, (x0, x1) in enumerate(zip(xs, xs[1:])):
        cells = [image[y0+padding:y1-padding, x0+padding:x1-padding] for y0, y1 in zip(ys, ys[1:])]
        if footer_seen:
            bottom = min(height, ys[-1] + int(np.median(np.diff(ys)))) if reviewed_page is not None else height
            cells.append(image[footer_top:bottom, x0+padding:x1-padding])
        if reviewed_page is None and _ocr_column(cells[:1], "chi_tra+eng") != [expected[index]]:
            raise ValueError("CTBC ruled grid column heading differs")
        columns.append(_ocr_column(cells[1:], "eng" if index or reviewed_page is not None else "chi_tra+eng",
                                  whitelist="0123456789,." if index else "",
                                  word_separator="" if index else " "))

    def whole_number(text):
        text = text.replace(",.", ",").replace(".,", ",")
        if re.fullmatch(r"(?:\d+|\d{1,3}(?:[,.]\d{3})+)", text) is None:
            raise ValueError("CTBC ruled grid contains an unresolved integer")
        return int(re.sub(r"[,.]", "", text))

    rows, totals = [], None
    checked = []
    for row_number, (label, amount, value, weight) in enumerate(zip(*columns, strict=True), 1):
        if reviewed_page is not None:
            fix = reviewed_page["cells"].get(str(row_number), {})
            label = fix.get("name", " ".join(label.split()))
            amount, value, weight = fix.get("face", amount), fix.get("value", value), fix.get("weight", weight)
        name = re.sub(r"(?<=\d)[.,]\s*(?=\d)" if reviewed_page is not None else r"(?<=\d)\.\s+(?=\d)", ".", label).strip()
        if not name or totals is not None or re.fullmatch(r"\d{1,3}(?:[,.]\d{1,2})?", weight) is None:
            raise ValueError("CTBC ruled grid contains an unresolved holding")
        figures = whole_number(amount), whole_number(value), Decimal(weight.replace(",", "."))
        if figures[-1] > 100:
            raise ValueError("CTBC ruled grid contains an invalid holding weight")
        if reviewed_page is not None:
            ratio = figures[-1]
            checked.append([name, figures[0], figures[1], str(ratio.normalize()) if ratio % 1 else str(int(ratio))])
        if re.sub(r"\s+", "", name).rstrip(":") == "合計":
            totals = figures
        else:
            rows.append((name, *figures))
    if totals is None and (not rows or footer_seen):
        raise ValueError("CTBC ruled grid has unexplained contents below the holdings")
    if reviewed_page is not None:
        encoded = json.dumps(checked, ensure_ascii=False, separators=(",", ":")).encode()
        if hashlib.sha256(encoded).hexdigest() != reviewed_page["sha256"]:
            raise ValueError(f"CTBC OCR differs from reviewed page {page.number + 1}")
    return observed, rows, totals


def _ctbc_reviewed_scan_pages():
    # The scan's full-page and isolated-column OCR disagreed on 7.25% and
    # the lower edge of page 1. Both values were checked against the image.
    first = (
        ("ADBCH 3 3/4 01/25/29", 95, 410626, "8.78"), ("ADBCH 3.74 07/12/29", 100, 431975, "9.24"),
        ("ADBCH 3.85 01/06/27", 20, 87530, "1.87"), ("ADBCH 4.39 09/08/27", 60, 271101, "5.8"),
        ("ADBCH 4.65 05/11/28", 90, 414217, "8.86"), ("CGB 3.59 08/03/27", 5, 22275, "0.48"),
        ("CGB 3.82 11/02/27", 5, 22657, "0.48"), ("EXIMCH 3.86 05/20/29", 70, 305168, "6.53"),
        ("EXIMCH 4.11 03/20/27", 20, 88890, "1.9"), ("EXIMCH 4.89 03/26/28", 90, 420249, "8.99"),
        ("SDBC 3.05 08/25/26", 20, 83711, "1.79"), ("SDBC 3.48 01/08/29", 80, 339069, "7.25"),
        ("SDBC 3.65 05/21/29", 40, 171759, "3.67"), ("SDBC 4.04 04/10/27", 65, 287643, "6.15"),
        ("SDBC 4.04 07/06/28", 100, 441232, "9.44"), ("SDBC 4.24 08/24/27", 65, 291040, "6.22"),
    )
    second = (("SDBC 4.88 02/09/28", 90, 419649, "8.97"),)
    return [("2019-12-31", [(name, quantity*1_000_000, Decimal(value), Decimal(weight))
                           for name, quantity, value, weight in rows], total)
            for rows, total in ((first, None), (second, (1_015_000_000, 4_508_791, Decimal("96.42"))))]


_CTBC_00796B_2020_SCANS = {
    "2020-03-31": ("74e535afaccc3a67415e1091c60016c9cfc3084fc6534bcee305488a12181f27", 1,
        (915, 4_166_923, "96.99"), (
        ("ADBCH 3 3/4 01/25/29", 85, 377783, "8.79"), ("ADBCH 3.74 07/12/29", 90, 400810, "9.33"),
        ("ADBCH 4.39 09/08/27", 60, 276348, "6.43"), ("ADBCH 4.65 05/11/28", 80, 376281, "8.76"),
        ("CGB 3.59 08/03/27", 5, 22613, "0.53"), ("CGB 3.82 11/02/27", 5, 22977, "0.53"),
        ("EXIMCH 3.86 05/20/29", 80, 359011, "8.36"), ("EXIMCH 4.89 03/26/28", 80, 381476, "8.88"),
        ("SDBC 3.48 01/08/29", 90, 393146, "9.15"), ("SDBC 3.65 05/21/29", 40, 177627, "4.13"),
        ("SDBC 4.04 04/10/27", 65, 293011, "6.82"), ("SDBC 4.04 07/06/28", 90, 407720, "9.49"),
        ("SDBC 4.24 08/24/27", 65, 296855, "6.91"), ("SDBC 4.88 02/09/28", 80, 381265, "8.88"))),
    "2020-06-30": ("86403a655a7b3ea21dcafa1d677ac7367080f8004465aab8f724d75ede1d1e38", 2,
        (915, 4_014_491, "96.13"), (
        ("ADBCH 3 3/4 01/25/29", 85, 364043, "8.72"), ("ADBCH 3.74 07/12/29", 90, 385367, "9.23"),
        ("ADBCH 4.39 09/08/27", 60, 265934, "6.37"), ("ADBCH 4.65 05/11/28", 80, 362394, "8.68"),
        ("CGB 3.59 08/03/27", 5, 21833, "0.52"), ("CGB 3.82 11/02/27", 5, 22302, "0.53"),
        ("EXIMCH 3.86 05/20/29", 80, 345884, "8.28"), ("EXIMCH 4.89 03/26/28", 80, 367157, "8.79"),
        ("SDBC 3.48 01/08/29", 90, 378446, "9.06"), ("SDBC 3.65 05/21/29", 40, 170572, "4.08"),
        ("SDBC 4.04 04/10/27", 65, 283048, "6.78"), ("SDBC 4.04 07/06/28", 90, 393261, "9.42"),
        ("SDBC 4.24 08/24/27", 65, 286696, "6.87"), ("SDBC 4.88 02/09/28", 80, 367554, "8.8"))),
    "2020-09-30": ("0c8bf52e0a9556687e2432c36778fc8f5b41bd2b4a4f6eebe2eaef2af41caae8", 3,
        (710, 3_062_617, "96.85"), (
        ("ADBCH 3 3/4 01/25/29", 65, 275499, "8.71"), ("ADBCH 3.74 07/12/29", 70, 296368, "9.37"),
        ("ADBCH 4.39 09/08/27", 10, 44457, "1.41"), ("ADBCH 4.65 05/11/28", 60, 270296, "8.55"),
        ("CGB 2.68 05/21/30", 50, 204315, "6.46"), ("CGB 3.13 11/21/29", 50, 211878, "6.7"),
        ("CGB 3.29 05/23/29", 50, 213893, "6.76"), ("CGB 3.82 11/02/27", 5, 22276, "0.7"),
        ("EXIMCH 3.86 05/20/29", 60, 256037, "8.1"), ("EXIMCH 4.89 03/26/28", 60, 274039, "8.67"),
        ("SDBC 3.48 01/08/29", 70, 291162, "9.21"), ("SDBC 3.65 05/21/29", 40, 168432, "5.33"),
        ("SDBC 4.04 07/06/28", 60, 259954, "8.22"), ("SDBC 4.88 02/09/28", 60, 274011, "8.66"))),
    "2020-12-31": ("dc59718c04c21a88841213b526999711917e0f0f46b453977645f93248049538", 4,
        (735, 3_234_835, "89.81"), (
        ("ADBCH 3 3/4 01/25/29", 55, 239475, "6.65"), ("ADBCH 3.74 07/12/29", 60, 260803, "7.24"),
        ("ADBCH 4.65 05/11/28", 60, 277349, "7.7"), ("CGB 2.68 05/21/30", 60, 248666, "6.9"),
        ("CGB 3 1/4 11/22/28", 50, 216701, "6.02"), ("CGB 3.13 11/21/29", 70, 300461, "8.34"),
        ("CGB 3.29 05/23/29", 60, 260658, "7.24"), ("EXIMCH 3.86 05/20/29", 60, 262812, "7.3"),
        ("EXIMCH 4.89 03/26/28", 50, 235306, "6.53"), ("SDBC 3.48 01/08/29", 60, 256769, "7.13"),
        ("SDBC 3.65 05/21/29", 40, 172961, "4.8"), ("SDBC 4.04 07/06/28", 60, 267660, "7.43"),
        ("SDBC 4.88 02/09/28", 50, 235214, "6.53"))),
}


def _ctbc_scan_holdings(document, filing: dict, last_session: str | None, raw: bytes) -> list[dict]:
    period = date.fromisoformat(filing['date'])
    weekday = period - timedelta(days=max(period.weekday() - 4, 0))
    valid_dates = {period.isoformat(), weekday.isoformat(), last_session}
    holdings = []
    totals = None
    portfolio_days = set()
    reviewed = None
    grid_profile = None
    if filing["fund_symbol"] in {"00847B", "00848B", "00864B"} and filing.get("market") == "tpex":
        config = Path(__file__).resolve().parents[1] / "configs/tw_etf_ctbc_grid_review.json"
        profile = json.loads(config.read_bytes()).get(f"{filing['fund_symbol']}/{period}")
        if (profile and len(profile["pages"]) == document.page_count
                and hashlib.sha256(raw).hexdigest() == profile["source_sha256"]):
            grid_profile = profile["pages"]
    if filing.get('filing_path') == CTBC_REVIEWED_SCAN_PATH:
        if (filing['fund_symbol'] != '00796B' or filing['date'] != '2019-12-31' or filing['market'] != 'tpex'
                or document.page_count != 2 or hashlib.sha256(raw).hexdigest() != CTBC_REVIEWED_SCAN_SHA256):
            raise ValueError('CTBC reviewed scan identity differs from the original two pages')
        reviewed = _ctbc_reviewed_scan_pages()
    elif filing["fund_symbol"] == "00796B" and period.isoformat() in _CTBC_00796B_2020_SCANS:
        digest, quarter, reviewed_total, rows = _CTBC_00796B_2020_SCANS[period.isoformat()]
        source_path = f"/nas/o_t78fun/2020/A00026_04_06_00796B_20200{quarter}.pdf"
        if (filing.get("filing_path") == source_path and filing["market"] == "tpex"
                and document.page_count == 1 and hashlib.sha256(raw).hexdigest() == digest):
            # Values with imperfect render agreement were read on the exact
            # original scan. A different filing falls through to dual OCR.
            face, value, weight = reviewed_total
            reviewed = [(period.isoformat(), [(n, q*1_000_000, v, Decimal(w)) for n, q, v, w in rows],
                         (face*1_000_000, value, Decimal(weight)))]
    for page in document:
        method = "ctbc_scan_reviewed_cells_v1"
        if reviewed:
            first = reviewed[page.number]
        elif grid_profile is not None:
            method = "ctbc_grid_cells_verified_against_original_v1"
            first = _ctbc_grid_rows(page, filing, valid_dates, 230, reviewed_page=grid_profile[page.number])
        else:
            method = "ctbc_scan_grid_dual_render_v1"
            try:
                first = _ctbc_grid_rows(page, filing, valid_dates, 230)
                if first != _ctbc_grid_rows(page, filing, valid_dates, 270):
                    raise ValueError("CTBC ruled cell readings disagree")
            except ValueError:
                method = "ctbc_scan_dual_render_reconciled_v1"
                first = _ctbc_scan_rows(page, filing, valid_dates, 230)
                if first != _ctbc_scan_rows(page, filing, valid_dates, 260):
                    raise ValueError(f"CTBC scan independent OCR disagrees on page {page.number+1}")
        observed, rows, footer = first
        portfolio_days.add(observed)
        if footer is not None:
            if totals is not None or page.number != document.page_count-1:
                raise ValueError("CTBC scan holdings total is outside the final page")
            totals = footer
        for index, (name, quantity, value, weight) in enumerate(rows, 1):
            holdings.append(dict(**filing, asset_type="bond", asset_name=name,
                quantity=quantity, quantity_unit="face_value_as_reported", source_quantity_label="持債面額",
                market_value_twd_thousands=value, market_value_fund_currency_thousands=None, holding_weight_pct=weight,
                holding_row=len(holdings)+1, source_page=page.number+1, source_page_row=index,
                source_portfolio_date=observed, source_read_method=method,
                source_identity_basis="ocr_embedded_fund_code_and_portfolio_date"))
    if (not holdings or len(portfolio_days) != 1 or totals is None
            or sum(row['quantity'] for row in holdings) != totals[0]
            or abs(sum(row['market_value_twd_thousands'] for row in holdings)-totals[1]) > Decimal('0.5')*(len(holdings)+1)
            or abs(sum(row['holding_weight_pct'] for row in holdings)-totals[2]) > Decimal('0.005')*(len(holdings)+1)):
        raise ValueError("CTBC scan rows do not reconcile to the printed face value, market value and weight")
    return holdings


def _comparison_values(values):
    return tuple(sorted(filter(lambda value: value is not None, values)))


def _yuanta_comparison_rows(text: str, filing: dict, period: date) -> tuple[Counter, bool] | None:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if "檢核比對符合" not in lines:
        return None
    marker = lines.index("檢核比對符合")
    metadata, body = lines[:marker], lines[marker + 1:]
    compact = re.sub(r"\s+", "", "".join(metadata))
    code = re.findall(r"代號:?(00[0-9A-Z]{2,10})(?![0-9A-Z])", compact)
    quarter = f"季別:{period.year-1911}年第{(period.month-1)//3+1}季"
    if (not compact.startswith("元大證券投資信託股份有限公司") or code != [filing["fund_symbol"]]
            or quarter not in compact or metadata.count("市值(新台幣千元)") != 2):
        raise ValueError("Yuanta audit appendix identity differs")

    def numbers(values):
        return _comparison_values(map(_pdf_holding_number, values))

    def label(value):
        return re.sub(r"\s+", "", value).upper()

    footer = False
    rows = Counter()
    index = 0
    while index < len(body):
        if body[index] == "合計":
            summary = body[index+1:index+7]
            if len(summary) != 6 or not numbers(summary[:3]) or numbers(summary[:3]) != numbers(summary[3:]):
                raise ValueError("Yuanta audit appendix totals differ")
            index += 7
            footer = index == len(body)
            continue
        row = body[index:index+8]
        if len(row) != 8:
            raise ValueError("Yuanta audit appendix has an incomplete paired row")
        lhs, rhs = label(row[0]), label(row[4])
        numbers_left, numbers_right = numbers(row[1:4]), numbers(row[5:])
        if (not numbers_left or numbers_left != numbers_right or not lhs or not rhs
                or not (lhs.startswith(rhs) or rhs.startswith(lhs))):
            raise ValueError("Yuanta audit pair does not reproduce the same original row")
        rows[numbers_left] += 1
        index += 8
    if not rows:
        raise ValueError("Yuanta audit appendix has no paired holdings")
    return rows, footer


def _cathay_split_2016_holdings(document, filing: dict) -> list[dict] | None:
    if (filing.get("manager_code") != "A00037" or filing["date"] != "2016-12-31"
            or filing.get("market") != "twse" or document.page_count != 2):
        return None
    left, right = ([line.strip() for line in normalize("NFKC", page.get_text()).splitlines() if line.strip()]
                   for page in document)
    if (left[:3] != ["資產名稱", "持有數量(股/口)", "市值(新台幣千元)"] or not right
            or right[0] != "佔淨資產價值比率(%)"):
        return None
    candidates = [index for index, cell in enumerate(left) if cell == "合計"]
    if len(candidates) != 1:
        raise ValueError("Cathay split report has no unique totals row")
    total = candidates[0]
    title = re.sub(r"\s+", "", "".join(left[total+2:]))
    code = re.findall(r"代號:?(00[0-9A-Z]{2,10})(?![0-9A-Z])", title)
    if (not title.startswith("民國105年第4季國泰") or code != [filing["fund_symbol"]]
            or not title.endswith("每季投資資產內容及比率申報日期:105/01/10")
            or total < 6 or (total - 3) % 3 or len(right) != (total - 3)//3 + 2):
        raise ValueError("Cathay split report identity or column cardinality differs")
    rows = []
    for offset in range(3, total, 3):
        name, amount, value = left[offset:offset+3]
        index = len(rows) + 1
        quantity, value, weight = map(_pdf_holding_number, (amount, value, right[index]))
        if quantity is None or value is None or weight is None:
            raise ValueError("Cathay split report has an unresolved numeric cell")
        rows.append(dict(**filing, asset_type="portfolio_asset", source_asset_type=None, asset_name=name,
            quantity=quantity, quantity_unit=None, source_quantity_label="持有數量(股/口)",
            market_value_twd_thousands=value, market_value_fund_currency_thousands=None,
            holding_weight_pct=weight, holding_row=index, source_report_date=None,
            source_inconsistent_report_date="2016-01-10", source_read_method="cathay_horizontal_page_split_v1",
            source_identity_basis="embedded_fund_quarter_complete_paired_columns_and_totals"))
    for column, printed, tick in (("market_value_twd_thousands", left[total+1], Decimal(".5")),
                                  ("holding_weight_pct", right[-1], Decimal(".005"))):
        expected = _pdf_holding_number(printed)
        if expected is None or abs(sum(row[column] for row in rows) - expected) > tick * (len(rows) + 1):
            raise ValueError(f"Cathay split report differs from its {column} total")
    return rows


def mops_etf_pdf_holdings(raw: bytes, filing: dict, *, last_session: str | None = None) -> list[dict]:
    import fitz

    if not raw.startswith(b"%PDF-"):
        raise ValueError("MOPS filing response is not a PDF")
    holdings = []
    filing_dates = set()
    embedded_funds = set()
    embedded_periods = set()
    asset_dates = set()
    currency_dates = set()
    exact_title = False
    explicit_empty = False
    period = date.fromisoformat(filing["date"])
    weight_fields = {"持股比率(%)", "持有比率(%)", "持債比率(%)", "持債/股比率(%)", "投資比率(%)",
                     "佔淨資產比率(%)", "占淨資產比率(%)", "佔淨資產價值比率(%)", "占淨資產價值比率(%)",
                     "佔淨資產價值之比率(%)", "市值佔淨資產比率(%)", "市值佔淨資產價值比率(%)",
                     "市值佔淨資產價值比例(%)", "佔淨資產(%)", "占淨資產(%)"}
    quantity_units = {"持股量(股)": "shares", "持股量(股數)": "shares", "持有股數": "shares",
                      "持有面額": "face_value_as_reported",
                      "面額": "face_value_as_reported", "持債量(面額)": "face_value_as_reported",
                      "持債面額": "face_value_as_reported", "投資面額": "face_value_as_reported",
                      "持債量(股)": "shares_as_reported", "持股量": None, "持有數量(股/口/面額)": None,
                      "持有數量(股/口/單位數)": None, "持有數量(股/面額/口)": None, "持有數量(股/口)": None,
                      "持股量/投資面額": None, "持有面額/股": None, "持有面額(債)/持股量(股)": None}
    labels = {"股票名稱": "stock", "債券名稱": "bond", "債券/股票名稱": "portfolio_asset",
              "資產名稱": "portfolio_asset", "標的名稱": "portfolio_asset", "名稱": "portfolio_asset"}
    totals = {"合計", "小計", "總計", "總合計"}
    prior_layout = None
    prior_text = ""
    fuhwa_total = None
    fuhwa_pages = 0
    audit_position_counts = Counter()
    audit_closed = False
    repaired_totals = None
    cathay_year_end_total = None
    taishin_portfolio_layout = False
    taishin_stock_total = None

    def read_header_clock(source):
        for year, quarter in re.findall(r"(?<!\d)(\d{2,4})年(?:第)?0?([1-4])季", source):
            embedded_periods.add((int(year) + (1911 if len(year) < 4 else 0), int(quarter)))
        for reported in re.findall(r"申報日期:?(\d{2,4}[/.-]\d{1,2}[/.-]\d{1,2})", source):
            parts = reported.replace("-", "/").replace(".", "/").split("/")
            filing_dates.add(date(*map(int, parts)).isoformat() if len(parts[0]) == 4 else _roc_date("/".join(parts)))

    def header(fields, typed):
        if len(fields) != 4:
            return None
        label, unit, value, weight = fields
        if (label not in labels or unit not in quantity_units or weight not in weight_fields
                or value.replace("仟", "千") not in {"市值(新台幣千元)", "市值(新臺幣千元)", "市值(計價幣千元)"}):
            return None
        mixed = not typed and filing["fund_symbol"].endswith("T")
        return ("portfolio_asset" if mixed else labels[label], "計價幣" not in value, unit,
                None if mixed else quantity_units[unit])

    with fitz.open(stream=raw, filetype="pdf") as document:
        if document.is_repaired and filing.get("manager_code") == "A00043" and document.page_count == 1:
            text = normalize("NFKC", document[0].get_text())
            footer = re.findall(r"(?m)^合計\s*\n([0-9,]+)\s*\n([0-9.]+)%?\s*$", text)
            if len(footer) == 1:
                repaired_totals = tuple(map(_pdf_holding_number, footer[0]))
        if not document.page_count or (document.is_repaired and repaired_totals is None) or document.is_encrypted:
            raise ValueError("Invalid or inaccessible MOPS PDF")
        if document.page_count == 1 and filing.get("manager_code") in {"A00005","A00037"}:
            page_text = re.sub(r"\s", "", normalize("NFKC", document[0].get_text()))
            if ("單位淨值與標的指數歷史表現比較表" in page_text or
                    ("ETF單位淨資產價值之累計漲跌幅度" in page_text and "三個月" in page_text and "年度至今" in page_text)):
                raise ValueError("MOPS index supplied a fund performance comparison instead of a holdings disclosure")
        if filing.get("manager_code") == "A00005":
            from downloader import tw_etf_yuanta_bitmap
            if filing.get("filing_path") in tw_etf_yuanta_bitmap.REPORTS:
                return tw_etf_yuanta_bitmap.holdings(document, raw, filing)
        if filing.get("filing_path") == FUBON_INDIA_REVIEWED_PATH:
            return _fubon_india_equities(document, raw, filing)
        if filing.get("filing_path") == "/nas/t78fun/2023/A00037_05_06_00736_202304.pdf":
            return _cathay_emerging_report(document, raw, filing)
        if ranked := _ranked_top_five(document, filing):
            return ranked
        if split := _cathay_split_2016_holdings(document, filing):
            return split
        if (filing.get("filing_path") == "/nas/t78fun/2023/A00037_05_06_00732_202301.pdf"
                and filing["fund_symbol"] == "00732" and filing["date"] == "2023-03-31"
                and document.page_count == 1
                and hashlib.sha256(raw).hexdigest() == "a802fbe3a4839e6ed3f570e4cddc452a3dca65b88a6b5607f90ec7197b552424"):
            # The exact liquidation-period quarterly statement prints zero
            # in all three total columns and contains no asset rows.
            return []
        if filing.get("manager_code") == "A00041" and filing["fund_symbol"] == "008201":
            return _kgi_008201_weights(document, filing)
        if filing.get("manager_code") == "A00047" and (taishin := _taishin_raster_header_holdings(document, filing)):
            return taishin
        if (filing.get("manager_code") == "A00026" and 1 <= document.page_count <= 40
                and not document[0].get_text().strip()):
            return _ctbc_scan_holdings(document, filing, last_session, raw)
        if filing.get("filing_path") in FUBON_REVIEWED_SCANS:
            return _fubon_reviewed_scan(document, raw, filing)
        if filing["fund_symbol"] == "00667":
            from downloader.tw_etf_vector_ocr import FILING_PATH, parse_00667_quarter
            if filing.get("filing_path") == FILING_PATH:
                return parse_00667_quarter(document, filing, hashlib.sha256(raw).hexdigest())
        if (filing["fund_symbol"] in {"0080", "0081"} and filing.get("manager_code") == "A00004"
                and not document[0].get_text().strip()):
            from downloader.tw_etf_offshore_ocr import apply_reviewed_scan_names, parse_offshore_scan
            return apply_reviewed_scan_names(parse_offshore_scan(document, filing), hashlib.sha256(raw).hexdigest())
        if filing.get("manager_code") == "A00025":
            if filing["fund_symbol"] == "00858" and (positions := _sinopac_embedded_font_holdings(document, filing)):
                return positions
            try:
                if positions := _sinopac_aligned_layout(document, filing):
                    return positions
            except ValueError:
                pass  # Other SinoPac layouts still require the normal PDF parser.
        for page in document:
            original = normalize("NFKC", page.get_text())
            text = re.sub(r"\s+", "", original)
            embedded_funds.update(re.findall(r"(?:代號|代碼)\s*:?\s*(00[0-9A-Z]{2,10})(?![0-9A-Z])", original))
            read_header_clock(text)
            if filing.get("manager_code") == "A00045":
                filing_dates.update(_roc_date(clock.replace("-", "/")) for clock in re.findall(
                    r"(?m)^\s*(\d{2,3}-\d{2}-\d{2})[ \t]*\n[ \t]*申報日期:[ \t]*$", original))
            if filing.get("manager_code") == "A00005":
                audit = _yuanta_comparison_rows(original, filing, period) if holdings else None
                if audit is not None:
                    if audit_closed or audit[1] and page.number != document.page_count - 1:
                        raise ValueError("Yuanta audit appendix totals are not on its final page")
                    audit_position_counts.update(audit[0])
                    audit_closed = audit[1]
                    continue
                if audit_position_counts:
                    raise ValueError("Yuanta holdings page appeared after its audit appendix")
            if filing.get("manager_code") == "A00047" and ("庫存日:" in text or taishin_portfolio_layout):
                taishin_portfolio_layout = True
                page_numbers = re.findall(r"頁次:(\d+)/(\d+)", text)
                portfolio_days = re.findall(r"庫存日:(\d{2,3}/\d{1,2}/\d{1,2})", text)
                if ("持股明細表" not in text or "公司代號:A0047公司名稱:台新投信" not in text
                        or page_numbers != [(str(page.number + 1), str(document.page_count))]
                        or len(portfolio_days) != 1):
                    raise ValueError("Taishin stock report page identity differs")
                asset_dates.add(_roc_date(portfolio_days[0]))
                filing_dates.update(_roc_date(day) for day in re.findall(r"申報日:(\d{2,3}/\d{1,2}/\d{1,2})", text))
            if filing.get("manager_code") == "A00010" and "公司代號:A00010" in text:
                fund_title = {"00665L": "恒生國企單日正向兩倍基金(原名:香港H股單日正向",
                              "00666R": "恒生國企單日反向一倍基金(原名:香港H股單日反向"}.get(filing["fund_symbol"])
                if fund_title:
                    exact_title |= any(re.sub(r"\s+", "", line).startswith(fund_title) for line in original.splitlines())
            if filing.get("manager_code") == "A00037" and period.month == 12:
                currency_dates.update(_roc_date(clock) for clock in re.findall(
                    r"參考匯率/日期:[^\n,]+,\s*(\d{2,3}/\d{1,2}/\d{1,2})(?:\n|$)", original))
            if filing.get("manager_code") == "A00022" and "公司代號:A00022" in text:
                printed = re.sub(r"\s+", "", normalize("NFKC", filing.get("fund_name", "")))
                printed = printed.rsplit("證券投資信託基金之", 1)[-1].replace("證券投資信託基金", "基金")
                # Some PDFs printed an explicitly blank code. Require the
                # entire same issuer's fund title immediately before it.
                if printed.startswith("復華") and len(printed) >= 9:
                    exact_title |= ("每季投資資產內容及比率" in text and any(
                        re.sub(r"\s+", "", line).startswith(printed + "(代號:)") for line in original.splitlines()))
            if filing.get("manager_code") == "A00026" and "中國信託證券投資信託股份有限公司" in text:
                title = {
                    "00752": "中國信託MSCI中國外資自由投資50不含A及B股ETF證券投資信託基金",
                    "00753L": "中國信託MSCI中國外資自由投資50不含A及B股單日正向2倍ETF證券投資信託基金",
                }.get(filing["fund_symbol"])
                if title:
                    exact_title |= title in {re.sub(r"\s+", "", line) for line in original.splitlines()}
            # Several issuers print a portfolio date beside the exact fund ID.
            # Standalone 日期 / 資料日期 do not describe public release or FX rates.
            for observed in re.findall(r"(?m)^\s*(?:資料)?日期\s*:\s*(\d{2,4}[/.-]\d{1,2}[/.-]\d{1,2})\s*$", original):
                parts = re.split(r"[/.-]", observed)
                asset_dates.add(date(*map(int, parts)).isoformat() if len(parts[0]) == 4 else _roc_date("/".join(parts)))
            if filing.get("manager_code") == "A00022" and "每季投資資產內容及比率" in text:
                aligned = _fuhwa_aligned_rows(page, header)
                if aligned is not None:
                    positions, (kind, in_twd, quantity_label, quantity_unit), page_total = aligned
                    fuhwa_pages += 1
                    if page_total is not None:
                        if fuhwa_total is not None or page.number != document.page_count - 1:
                            raise ValueError("Fuhwa holdings total is not at the end of the source filing")
                        fuhwa_total = page_total
                    for row, (name, quantity, value, weight) in enumerate(positions, 1):
                        market_value = _pdf_holding_number(value)
                        holdings.append(dict(**filing, asset_type=kind, source_asset_type=None, asset_name=name,
                            quantity=_pdf_holding_number(quantity), quantity_unit=quantity_unit,
                            source_quantity_label=quantity_label, holding_weight_pct=_pdf_holding_number(weight),
                            market_value_twd_thousands=market_value if in_twd else None,
                            market_value_fund_currency_thousands=None if in_twd else market_value,
                            holding_row=len(holdings)+1, source_page=page.number+1, source_page_row=row,
                            source_read_method="fuhwa_aligned_glyph_rows_v1"))
                    continue
            table_seen = False
            totals_only = False
            tables = page.find_tables().tables
            for table in tables:
                cells_by_row = table.extract()
                while cells_by_row and len(cells_by_row[0]) > 4 and all(not _must_text(c[-1]) for c in cells_by_row):
                    cells_by_row = [cells[:-1] for cells in cells_by_row]
                typed = any(len(row) == 5 and _must_text(row[0]) == "標的種類" for row in cells_by_row)
                width = 5 if typed else 4
                columns = tuple(range(width))
                if cells_by_row and not typed and len(cells_by_row[0]) > width:
                    # The PDF's title grid can add columns inside a holding
                    # table. Project only a complete header with empty gaps
                    # on every body row after it.
                    for index, row in enumerate(cells_by_row):
                        fields = [(i, re.sub(r"\s+", "", normalize("NFKC", cell)))
                                  for i, value in enumerate(row) if (cell := _must_text(value))]
                        if not header([label for _, label in fields], False):
                            continue
                        selected = tuple(i for i, _ in fields)
                        extras = set(range(len(row))) - set(selected)
                        if not any(_must_text(body[i]) for body in cells_by_row[index + 1:] for i in extras):
                            columns = selected
                            cells_by_row = [[body[i] for i in selected] for body in cells_by_row]
                        break
                intervals = _pdf_column_intervals(table, columns)
                context = None
                if (prior_layout and intervals and prior_layout[0] == typed
                        and all(abs(a - b) <= 2 for candidate, prior in zip(intervals, prior_layout[1], strict=True)
                                for a, b in zip(candidate, prior, strict=True))):
                    context = prior_layout[2]
                for cells in cells_by_row:
                    stated_kind = _must_text(cells[0]) if typed else None
                    position = cells[1:] if typed else cells
                    if len(position) != 4:
                        continue
                    name, quantity, value, weight = (_must_text(cell) for cell in position)
                    normalized = [re.sub(r"\s+", "", normalize("NFKC", cell)) for cell in (name, quantity, value, weight)]
                    label = normalized[0]
                    header_context = header(normalized, typed)
                    if (not header_context and not typed and filing.get("manager_code") == "A00037"
                            and normalized == ["資產名稱", "持有數量(股/口)", "市值(新台幣千元)佔", ""]
                            and original.startswith("資產名稱\n持有數量(股/口)\n市值(新台幣千元)\n佔淨資產價值比率(%\n")):
                        # Read the complete header in the page's text layer
                        # when the border clips part of its final cell.
                        header_context = header([*normalized[:2], "市值(新台幣千元)", "佔淨資產價值比率(%)"], False)
                    if not any(normalized[1:]) and position[0]:
                        # Some issuers merge the column names into the last
                        # line of the title cell. A template match still binds
                        # all four columns and their stated units.
                        line = normalize("NFKC", position[0].splitlines()[-1]).split()
                        header_context = header(line, typed)
                        read_header_clock(label)
                    parts = [normalize("NFKC", cell or "").splitlines() for cell in position]
                    if (holdings and not typed and all(len(part) == 2 for part in parts)
                            and parts[0][-1].strip() in totals
                            and header([re.sub(r"\s+", "", part[0]) for part in parts], False)
                            and _pdf_holding_number(parts[2][-1]) is not None
                            and _pdf_holding_number(parts[3][-1]) is not None):
                        totals_only |= all(not any(_must_text(cell) for cell in row[1:])
                                           for row in cells_by_row if row is not cells)
                        continue
                    if header_context:
                        context = header_context
                        if intervals:
                            prior_layout = (typed, intervals, context)
                        table_seen = True
                        continue
                    first_cell = [s.strip() for s in (position[0] or "").splitlines() if s.strip()]
                    title = _MOPS_PRINTED_FUND_TITLES.get((filing.get("manager_code"), filing["fund_symbol"]))
                    if title and re.match(r"^民國\d{2,3}年第[1-4]季" + re.escape(title), label):
                        exact_title = True
                        read_header_clock(label)
                    if label in totals or (len(first_cell) == 2 and first_cell[0] in labels and first_cell[1] in totals):
                        if (label == "合計" and context and filing.get("manager_code") == "A00037"
                                and period.isoformat() == "2016-12-31" and document.page_count == 1
                                and cathay_year_end_total is None and not quantity and value and weight):
                            cathay_year_end_total = tuple(map(_pdf_holding_number, (value, weight)))
                        if taishin_portfolio_layout and label == "合計" and context:
                            if taishin_stock_total is not None:
                                raise ValueError("Taishin stock report has more than one holdings total")
                            taishin_stock_total = tuple(map(_pdf_holding_number, (quantity, value, weight)))
                        totals_only |= len(cells_by_row) <= 2
                        continue
                    if context and label == "本期無資料":
                        explicit_empty = True
                        continue
                    if not context or not name or not any(normalized[1:]):
                        continue
                    kind, value_in_twd, quantity_label, quantity_unit = context
                    if (filing.get("manager_code") == "A00037"
                            and (spill := re.fullmatch(r"([A-Z-])\s+(\d[\d,]*)", quantity))):
                        spilled_label = re.escape(name) + r"[ \t]*" + re.escape(spill[1])
                        adjacent = re.findall(rf"(?m)^([^\n]*{spilled_label})\s*\n\s*{re.escape(spill[2])}\s*\n"
                                              rf"\s*{re.escape(value)}\s*\n\s*{re.escape(weight)}\s*$", original)
                        if len(adjacent) == 1:
                            name, quantity = adjacent[0].strip(), spill[2]
                    amount = _pdf_holding_number(quantity)
                    market_value = _pdf_holding_number(value)
                    weight_pct = _pdf_holding_number(weight)
                    if taishin_stock_total is not None:
                        raise ValueError("Unexpected holding after Taishin stock total")
                    if amount is None and market_value is None and weight_pct is None:
                        raise ValueError("PDF holdings row has no reportable numeric data")
                    table_seen = True
                    row_kind = {"股票": "stock", "債券": "bond"}.get(stated_kind, kind)
                    row_unit = {"股票": "shares", "債券": "face_value_as_reported"}.get(stated_kind, quantity_unit)
                    holdings.append(dict(**filing, asset_type=row_kind, source_asset_type=stated_kind, asset_name=name,
                                         quantity=amount, quantity_unit=row_unit, source_quantity_label=quantity_label,
                                         market_value_twd_thousands=market_value if value_in_twd else None,
                                         market_value_fund_currency_thousands=None if value_in_twd else market_value,
                                         holding_weight_pct=weight_pct, holding_row=len(holdings) + 1))
                    if taishin_portfolio_layout:
                        holdings[-1]['source_page'] = page.number + 1
            if not table_seen:
                closing_total = re.fullmatch(r"合[ \t]*計\s*\n\s*([0-9,]+)\s*\n\s*([0-9,.]+)\s*\n\s*([0-9.]+)%?\s*",
                                              original.strip())
                if (holdings and closing_total and not tables and page.number == document.page_count - 1
                        and filing.get("manager_code") == "A00045"):
                    for column, total, tick in zip(("quantity", "market_value_twd_thousands", "holding_weight_pct"),
                                                   map(_pdf_holding_number, closing_total.groups()),
                                                   (0, Decimal("0.5"), Decimal("0.005")), strict=True):
                        values = [holding[column] for holding in holdings]
                        if None in values or abs(sum(values) - total) > tick * (len(values) + 1):
                            raise ValueError(f"Standalone PDF total differs for {column}")
                    continue
                if (holdings and filing.get("manager_code") == "A00037" and not tables and not page.get_images()
                        and text == "國泰證券投資信託股份有限公司公司代號:A0037公司名稱:國泰投信"):
                    continue  # A repeated, asset-free issuer divider can occur between country sections.
                empty_final_page = (not text and not tables and not page.get_images() and not page.get_drawings())
                header_only = bool(not tables and text and text in prior_text and not page.get_images())
                if not (holdings and page.number == document.page_count - 1
                        and (totals_only or header_only or empty_final_page)):
                    raise ValueError(f"Unsupported MOPS PDF holdings page {page.number + 1}")
            prior_text = text
        if fuhwa_pages:
            weights = [row['holding_weight_pct'] for row in holdings]
            if (fuhwa_pages != document.page_count or fuhwa_total is None or not weights or None in weights
                    or abs(sum(weights)-fuhwa_total) > Decimal('0.005')*(len(weights)+1)):
                raise ValueError("Fuhwa PDF holdings do not reconcile to all pages and the printed total")
    good_fund = embedded_funds == {filing["fund_symbol"]} or not embedded_funds and exact_title
    if audit_position_counts:
        original_counts = Counter(_comparison_values((holding["quantity"], holding["holding_weight_pct"],
            holding["market_value_twd_thousands"], holding["market_value_fund_currency_thousands"]))
            for holding in holdings)
        if not audit_closed or original_counts != audit_position_counts:
            raise ValueError("Yuanta audit appendix does not cover the complete original holdings")
    quarter = (period.year, (period.month - 1) // 3 + 1)
    # Quarter ends can fall on a weekend. Preserve the printed trading-day
    # value and accept it as an explicit portfolio date only for that boundary.
    last_weekday = period
    while last_weekday.weekday() >= 5:
        last_weekday -= timedelta(days=1)
    valid_portfolio_dates = {filing["date"], last_weekday.isoformat()}
    if last_session and filing.get("manager_code") in {"A00001", "A00016", "A00026", "A00037", "A00047", "5801"}:
        valid_portfolio_dates.add(last_session)
    good_period = embedded_periods == {quarter} or not embedded_periods and len(asset_dates) == 1
    if not good_fund or not good_period or len(asset_dates) > 1 or not asset_dates <= valid_portfolio_dates:
        raise ValueError(f"PDF fund or period does not match the MOPS index: {sorted(embedded_funds)}, {sorted(embedded_periods)}")
    # Reviewed Cathay year-end sheets can print January 10 with the year of
    # the portfolio. Verify the quarter against the FX header and retain the
    # erroneous clock as source text, without assigning a release date.
    bad_report_date = None
    verified_cathay_2016_totals = False
    if cathay_year_end_total and holdings and all(total is not None for total in cathay_year_end_total):
        pairs = [(h['market_value_twd_thousands'], h['holding_weight_pct']) for h in holdings]
        verified_cathay_2016_totals = (all(None not in pair for pair in pairs) and
            all(abs(sum(column) - total) <= tick * (len(holdings) + 1)
                for column, total, tick in zip(zip(*pairs), cathay_year_end_total,
                                               (Decimal('.5'), Decimal('.005')), strict=True)))
    if (filing.get("manager_code") == "A00037" and period.month == 12 and embedded_periods == {quarter}
            and embedded_funds == {filing["fund_symbol"]} and filing_dates == {f"{period.year}-01-10"}
            and (len(currency_dates) == 1 and currency_dates <= valid_portfolio_dates
                 or verified_cathay_2016_totals)):
        bad_report_date = filing_dates.pop()
    # The reviewed issuer document explicitly labels the quarter and reports
    # on March 28. Its FX date is not evidence of a March 31 portfolio value.
    early_report = (filing.get("manager_code") == "A00001" and filing["fund_symbol"] == "00911"
                    and period == date(2024, 3, 31) and embedded_funds == {"00911"} and embedded_periods == {quarter}
                    and filing_dates == {"2024-03-28"}
                    and hashlib.sha256(raw).hexdigest() == "6e342193803021cf756dc4eff3c12abaf885b5158cc13950d6475848f127f9bf")
    if (bool(holdings) == explicit_empty or len(filing_dates) > 1
            or not early_report and any(day < min(valid_portfolio_dates) for day in filing_dates)):
        raise ValueError("Missing holdings or discrepant MOPS PDF filing date")
    if taishin_portfolio_layout:
        if not taishin_stock_total or None in taishin_stock_total:
            raise ValueError("Taishin stock report has no complete printed total")
        for column, total, tick in zip(("quantity", "market_value_fund_currency_thousands", "holding_weight_pct"),
                                       taishin_stock_total, (0, Decimal("0.5"), Decimal("0.005")), strict=True):
            observed = [row[column] for row in holdings]
            if None in observed or abs(sum(observed) - total) > tick * (len(observed) + 1):
                raise ValueError(f"Taishin stock report does not reconcile its {column} total")
    if repaired_totals:
        values = [row['market_value_twd_thousands'] for row in holdings]
        weights = [row['holding_weight_pct'] for row in holdings]
        if (not values or None in values or None in weights
                or abs(sum(values)-repaired_totals[0]) > Decimal('0.5')*(len(values)+1)
                or abs(sum(weights)-repaired_totals[1]) > Decimal('0.005')*(len(weights)+1)):
            raise ValueError("Repaired street futures PDF does not reconcile to its printed totals")
    for holding in holdings:
        holding["source_report_date"] = next(iter(filing_dates), None)
        if early_report:
            holding["source_coverage"] = "as_reported_before_quarter_end"
            holding["source_fx_date"] = "2024-03-28"
        if bad_report_date:
            holding['source_inconsistent_report_date'] = bad_report_date
        if repaired_totals:
            holding['source_read_method'] = 'street_futures_pdf_recovered_xref_reconciled_v1'
        if taishin_portfolio_layout:
            holding['source_read_method'] = 'taishin_stock_inventory_date_and_totals_v1'
        if asset_dates:
            holding["source_portfolio_date"] = next(iter(asset_dates))
        if not embedded_funds:
            holding["source_identity_basis"] = "exact_printed_fund_title_and_quarter"
        elif not embedded_periods:
            holding["source_identity_basis"] = "embedded_fund_code_and_portfolio_date"
    return holdings


def yuanta_etf_holdings(raw: bytes, symbol: str, announcement_day: date) -> list[dict]:
    payload = json.loads(raw, parse_float=Decimal)
    if not isinstance(payload, dict) or not {"PCF", "InKind", "Cash", "FundWeights", "Memo"} <= payload.keys():
        raise ValueError("Unexpected Yuanta fund-disclosure response")
    package, holdings = payload["PCF"], payload["FundWeights"]
    if package is None and holdings is None:
        if all(payload[field] is None for field in ("InKind", "Cash", "Memo")):
            return []
        raise ValueError("Incomplete Yuanta disclosure response")
    if not isinstance(package, dict) or package.get("markcd") != symbol or package.get("anndate") != announcement_day.strftime("%Y%m%d"):
        raise ValueError(f"Yuanta disclosure identity differs from {symbol} {announcement_day}")
    subject_day = date.fromisoformat(package["trandate"])
    if subject_day > announcement_day:
        raise ValueError("Yuanta holding date is later than its announcement date")
    if holdings is None:
        return []
    summary = holdings.get("Summary") if isinstance(holdings, dict) else None
    if not isinstance(summary, dict) or not package.get("fundid") or summary.get("code") != package["fundid"]:
        raise ValueError("Yuanta fund holdings and package identifiers differ")
    records = []
    for field, asset_type, unit in (("StockWeights", "stock", "shares"), ("FutureWeights", "future", "contracts"),
                                    ("ETFWeights", "etf", "units"), ("BondWeights", "bond", "face_value_as_reported")):
        assets = holdings.get(field)
        if assets is None:
            continue
        if not isinstance(assets, list):
            raise ValueError(f"Malformed Yuanta holding group: {field}")
        for number, asset in enumerate(assets, 1):
            if not isinstance(asset, dict) or not asset.get("name") or not asset.get("code"):
                raise ValueError("Yuanta holdings omitted the instrument code or name")
            qty = asset.get("qty")
            amount = asset.get("FACE_AMT") if asset_type == "bond" else qty
            weight = asset["weights"]
            if any(isinstance(value, bool) or not isinstance(value, (int, Decimal)) or not Decimal(value).is_finite()
                   for value in (qty, amount, weight) if value is not None):
                raise ValueError("Malformed numeric value in Yuanta holdings")
            records.append(dict(date=subject_day.isoformat(), source_announcement_date=announcement_day.isoformat(),
                                source_package_uploaded_at_taipei=package.get("upddate"), fund_symbol=symbol,
                                fund_name=package.get("fullname"), asset_type=asset_type, asset_symbol=asset["code"],
                                asset_name=asset["name"], contract_month=asset.get("ym"),
                                holding_weight_pct=Decimal(weight) if weight is not None else None,
                                quantity=Decimal(amount) if amount is not None else None,
                                quantity_unit=unit if amount is not None else None,
                                source_qty=Decimal(qty) if qty is not None else None, holding_row=number))
    return records


def fubon_bond_holdings(raw: bytes, filing: dict, portfolio: date) -> list[dict]:
    """Read the publisher's dated fund assets, including its count and footer."""
    soup = BeautifulSoup(raw, "html.parser", from_encoding="utf-8")
    text = soup.get_text(" ", strip=True)
    symbol = filing["fund_symbol"]
    dates = re.findall(r"資料日期\s*[:：]\s*(\d{4}/\d{2}/\d{2})", text)
    nav_cells = re.findall(r"基金淨資產[（(]新台幣[）)]\s*([0-9,]+)", text)
    nav = _pdf_holding_number(nav_cells[0]) if len(nav_cells) == 1 else None
    if (filing.get("manager_code") != "A00010" or filing.get("market") != "tpex"
            or not re.search(rf"(?<![0-9A-Z]){re.escape(symbol)}\s+富邦", text)
            or dates != [portfolio.strftime("%Y/%m/%d")] or not nav or nav < 0
            or not 0 <= (date.fromisoformat(filing["date"]) - portfolio).days <= 3):
        raise ValueError("Fubon fund identity or portfolio date differs")
    matrix = [[[cell.get_text(" ", strip=True) for cell in tr.find_all(["th", "td"])]
               for tr in table.find_all("tr")] for table in soup.find_all("table")]
    tables = [rows for rows in matrix if rows and rows[0] == ["債券代碼", "債券名稱", "面額", "金額", "權重(%)"]]
    counts = [row[1] for rows in matrix for row in rows if len(row) == 4 and row[0] == "成分債券檔數"]
    if len(tables) != 1 or len(counts) != 1 or not counts[0].isdigit():
        raise ValueError("Fubon bond count or holdings table absent")
    table = tables[0]
    if len(table) < 3 or len(table[-1]) != 5 or table[-1][0] != "債券合計":
        raise ValueError("Fubon bond holdings footer absent")
    rows = []
    seen = set()
    for number, cells in enumerate(table[1:-1], 1):
        if len(cells) != 5:
            raise ValueError("Fubon bond row does not have five cells")
        code, name, face, value, weight = cells
        if not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}[0-9]", code) or code in seen or not name:
            raise ValueError("Fubon bond identity absent or repeated")
        amount, market_value, weight_pct = map(_pdf_holding_number, (face, value, weight))
        if any(n is None or n < 0 for n in (amount, market_value, weight_pct)):
            raise ValueError("Fubon bond value or unit missing")
        if abs(market_value * 100 / nav - weight_pct) > Decimal("0.0001"):
            raise ValueError("Fubon bond value does not reconcile to reported TWD NAV and weight")
        seen.add(code)
        rows.append(dict(**filing, asset_type="bond", asset_name=name, asset_symbol=code, quantity=amount,
                         quantity_unit="face_value_as_reported", source_quantity_label="面額",
                         source_value_twd=market_value, market_value_twd_thousands=market_value / 1000,
                         market_value_fund_currency_thousands=None, holding_weight_pct=weight_pct, holding_row=number,
                         source_portfolio_date=portfolio.isoformat(), source_report_date=None,
                         source_read_method="fubon_fund_assets_html_v1", source_coverage="issuer_bond_portfolio"))
    if len(rows) != int(counts[0]) or sum(row["source_value_twd"] for row in rows) != _pdf_holding_number(table[-1][3]):
        raise ValueError("Fubon bond count or value does not reconcile to the official total")
    return rows


def uobam_bond_holdings(raw: bytes, filing: dict, announcement: date) -> list[dict]:
    """Admit a dated UOB workbook's fund assets, a different section from PCF baskets."""
    from openpyxl import load_workbook

    if len(raw) > 2 * 1024**2 or not raw.startswith(b"PK\x03\x04"):
        raise ValueError("Unexpected UOB fund assets workbook")
    book = load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    try:
        if len(book.worksheets) != 1 or not 1 <= book.active.max_row <= 4096 or book.active.max_column != 5:
            raise ValueError("Unexpected UOB workbook shape")
        rows = list(book.active.values)
    finally:
        book.close()

    title = normalize("NFKC", str(rows[0][0]))
    dates = [cells[1] for cells in rows if cells[0] == "基金資產"]
    held = date.fromisoformat(filing["date"])
    if (not title.endswith(f"(證劵代碼:{filing['fund_symbol']}){announcement:%Y/%m/%d}")
            or dates != [f"資料日期：{held:%Y/%m/%d}"] or held > announcement):
        raise ValueError("UOB fund code, portfolio date or announcement differs")

    def amount(value):
        token = str(value).removeprefix("NT$").strip()
        result = _pdf_holding_number(token)
        if result is None or result < 0:
            raise ValueError("Unrecognized UOB holding amount")
        return result

    def exactly_one(label):
        values = [cells[1] for cells in rows if cells[0] == label]
        if len(values) != 1:
            raise ValueError(f"Missing unique UOB summary field {label}")
        return values[0]

    nav = amount(exactly_one("基金淨資產價值(元)"))
    count = exactly_one("成分檔數")
    columns = ("債券代號", "債券名稱", "持股權重(%)", "面額", "市值(元)")
    headings = [i for i, row in enumerate(rows) if row == columns and i and rows[i - 1][0] == "債券"]
    if nav <= 0 or type(count) is not int or not 0 < count < len(rows) or len(headings) != 1:
        raise ValueError("Incomplete UOB bond coverage evidence")
    start = headings[0] + 1
    body = rows[start:start + count]
    if len(body) != count or start + count >= len(rows) or any(rows[start + count]):
        raise ValueError("UOB bond body differs from the declared row count")
    records, seen = [], set()
    for isin, name, pct, face, value in body:
        if not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}\d", str(isin)) or isin in seen or not _must_text(name):
            raise ValueError("Invalid or duplicate UOB bond identity")
        seen.add(isin)
        weight, market_value = amount(pct), amount(value)
        if abs(market_value * 100 / nav - weight) > Decimal("0.01"):
            raise ValueError("UOB weight differs from the source market value and NAV")
        records.append(dict(**filing, asset_type="bond", source_asset_type="債券", asset_symbol=isin,
                            asset_name=name, quantity=amount(face), quantity_unit="face_value_as_reported",
                            source_quantity_label="面額", market_value_twd_thousands=market_value / 1000,
                            market_value_fund_currency_thousands=None, holding_weight_pct=weight,
                            holding_row=len(records) + 1, source_report_date=announcement.isoformat(),
                            source_read_method="uobam_fund_assets_workbook", source_identity_basis="embedded_fund_code_and_portfolio_date"))
    return records


def kgi_bond_holdings(raw: bytes, filing: dict, announcement: date) -> list[dict]:
    """Read the issuer's outstanding fund assets from the full dated bond sheet."""
    from warnings import catch_warnings, filterwarnings

    from openpyxl import load_workbook

    if len(raw) > 2 * 1024**2 or not raw.startswith(b"PK\x03\x04"):
        raise ValueError("Unexpected KGI fund assets workbook")
    try:
        with ZipFile(io.BytesIO(raw)) as archive:
            if sum(item.file_size for item in archive.infolist()) > 8 * 1024**2:
                raise ValueError("KGI fund assets workbook exceeds its extraction bound")
        with catch_warnings():
            # The issuer workbook has no styles and declares an A1 dimension.
            filterwarnings("ignore", message="Workbook contains no default style", category=UserWarning)
            workbook = load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    except BadZipFile as error:
        raise ValueError("Invalid KGI fund assets workbook") from error
    try:
        if workbook.sheetnames != ["申購買回清單公告", "債券", "持債特性"]:
            raise ValueError("Unexpected KGI fund assets worksheets")
        summary, bonds, profile = [], [], []
        for sheet, limit, destination in zip(workbook, (32, 2049, 3), (summary, bonds, profile), strict=True):
            sheet.reset_dimensions()
            destination.extend(islice(sheet.values, limit + 1))
            if not destination or len(destination) > limit:
                raise ValueError("Unexpected KGI fund assets sheet length")
    finally:
        workbook.close()

    held = date.fromisoformat(filing["date"])
    valuation_label = f"({held:%Y/%m/%d})每受益權單位淨資產價值(元)"
    fund_name = filing["fund_name"].removesuffix("證券投資信託基金") + "基金"
    if (held > announcement or sum(bool(row) and row[0] == valuation_label for row in summary) != 1
            or len(profile) != 3 or len(profile[0]) < 2 or len(profile[1]) < 2
            or profile[0][1] != "成分債券檔數" or profile[1][0] != fund_name):
        raise ValueError("KGI fund name or portfolio date differs")
    count = profile[1][1]
    headings = ("債券代碼", "債券名稱", "面額", "市值", "持債比例%")
    if type(count) is not int or count <= 0 or len(bonds) != count + 1 or bonds[0] != headings:
        raise ValueError("KGI bond body differs from the declared row count or schema")

    records, seen = [], set()
    for row in bonds[1:]:
        if len(row) != len(headings):
            raise ValueError("Unexpected KGI bond row format")
        code, name, face, value, pct = row
        if not re.fullmatch(r"[A-Z0-9]{9,12}", str(code)) or code in seen or not _must_text(name):
            raise ValueError("Invalid or duplicate KGI bond identity")
        quantity, market_value, weight = (_pdf_holding_number(str(value)) for value in (face, value, pct))
        if None in (quantity, market_value, weight) or min(quantity, market_value, weight) < 0 or weight > 100:
            raise ValueError("Invalid KGI bond amount or weight")
        seen.add(code)
        records.append(dict(**filing, asset_type="bond", source_asset_type="債券", asset_symbol=code,
                            asset_name=name, quantity=quantity, quantity_unit="face_value_as_reported",
                            source_quantity_label="面額", market_value_twd_thousands=None,
                            market_value_fund_currency_thousands=None, source_market_value=market_value,
                            source_market_value_unit="native_currency_as_reported", holding_weight_pct=weight,
                            holding_row=len(records) + 1, source_report_date=announcement.isoformat(),
                            source_read_method="kgi_fund_assets_workbook", source_identity_basis="embedded_fund_name_and_portfolio_date"))
    return records
