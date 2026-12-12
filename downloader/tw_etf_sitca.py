"""Read the fund association's quarterly, at-least-one-percent holdings disclosure."""

from datetime import date
from decimal import Decimal
import re
from unicodedata import normalize

from bs4 import BeautifulSoup


URL = "https://www.sitca.org.tw/ROC/Industry/IN2630.aspx?pid=IN22601_05"
PREFIX = "ctl00$ContentPlaceHolder1$"


def form_identity(soup):
    controls = []
    for name in ("ddlQ_YM", "ddlQ_Comid"):
        selected = soup.find("select", attrs={"name": PREFIX + name})
        opt = selected.find("option", selected=True) if selected else None
        controls.append(opt["value"] if opt else None)
    return tuple(controls)


def normalize_fund_name(value):
    text = (
        re.sub(r"\s", "", normalize("NFKC", value))
        .replace("臺", "台")
        .replace("證券投資信託基金", "基金")
    )
    return re.sub(r"\(本基金[^()]*\)$", "", text)


def response_table(raw):
    soup = BeautifulSoup(raw.decode("utf-8-sig"), "lxml")
    if "基金投資明細-季占基金淨資產價值1%以上" not in soup.get_text(strip=True):
        raise ValueError("SITCA quarterly holdings report identity differs")
    for table in reversed(soup.find_all("table")):
        rows = table.find_all("tr", recursive=False)
        if not rows and (body := table.find("tbody", recursive=False)):
            rows = body.find_all("tr", recursive=False)
        if not rows:
            continue
        header = [
            re.sub(r"\s", "", cell.get_text())
            for cell in rows[0].find_all(["td", "th"], recursive=False)
        ]
        if (
            header[:5]
            == [
                "基金名稱",
                "標的種類",
                "標的代號或BloombergIsinCode",
                "標的名稱",
                "金額",
            ]
            and len(header) == 9
            and "比例(%)" in header[-1]
        ):
            break
    else:
        raise ValueError("SITCA response contains no recognized investment table")
    groups, i = {}, 1
    while i < len(rows):
        cells = rows[i].find_all("td", recursive=False)
        if len(cells) != 9:
            raise ValueError("SITCA fund group is missing its first row")
        name = cells[0].get_text(" ", strip=True)
        size = int(cells[0].get("rowspan", 1))
        end = i + size
        if size < 1 or end >= len(rows) or name in groups:
            raise ValueError("SITCA fund group overlaps or lacks its subtotal")
        details = []
        for index, tr in enumerate(rows[i:end]):
            record = [
                v.get_text(" ", strip=True) for v in tr.find_all("td", recursive=False)
            ]
            record = record[1:] if index == 0 else record
            if len(record) != 8 or not record[2]:
                raise ValueError("SITCA asset group contains a malformed detail")
            details.append(record)
        footer = [
            v.get_text(strip=True) for v in rows[end].find_all("td", recursive=False)
        ]
        if len(footer) != 2 or footer[0] != "合計":
            raise ValueError("SITCA fund subtotal is missing")
        groups[name] = (details, footer[1])
        i = end + 1
    return form_identity(soup), groups


def positions(identity, groups, filing):
    period = date.fromisoformat(filing["date"])
    company = (
        "A" + str(int(filing["manager_code"][1:])).zfill(4)
        if re.fullmatch(r"A\d+", filing["manager_code"])
        else None
    )
    if identity != (period.strftime("%Y%m"), company):
        raise ValueError(
            "SITCA selected quarter or manager does not match the requested scope"
        )
    target = normalize_fund_name(filing["fund_name"])
    matches = [k for k in groups if normalize_fund_name(k) == target]
    if not matches:
        # The legal name can include the umbrella while the association prints
        # only the subfund. Match inside one verified manager and quarter.
        manager = {
            "A0001": "兆豐",
            "A0005": "元大",
            "A0016": "群益",
            "A0022": "復華",
            "A0026": "中國信託",
            "A0037": "國泰",
            "A0047": "台新",
        }.get(company)
        if manager:

            def subfund(name):
                normalized = normalize_fund_name(name)
                if "傘型" in normalized and "基金之" in normalized:
                    normalized = normalized.split("基金之", 1)[1]
                return normalized.removeprefix(manager)

            matches = [k for k in groups if subfund(k) == subfund(target)]
    if len(matches) != 1:
        return []
    name = matches[0]
    details, reported = groups[name]
    rows = []
    for index, (
        kind,
        code,
        asset,
        amount,
        guarantor,
        subordinated,
        units,
        pct,
    ) in enumerate(details, 1):
        ratio = Decimal(pct.replace(",", ""))
        # Only a subfund has beneficiary units. The zero in that column for a stock is not a share count.
        unit_number = (
            Decimal(units.replace(",", ""))
            if units and re.fullmatch(r"[\d,.]+", units)
            else None
        )
        actual_units = unit_number if unit_number and "基金" in kind else None
        rows.append(
            dict(
                **filing,
                holding_row=index,
                asset_type="fund"
                if "基金" in kind
                else "stock"
                if "股票" in kind or kind in {"國內上市", "國內上櫃"}
                else "reported_investment",
                asset_name=asset,
                asset_symbol=code or None,
                source_asset_type=kind,
                quantity=actual_units,
                quantity_unit="units" if actual_units else None,
                holding_weight_pct=ratio,
                market_value_twd_thousands=None,
                market_value_fund_currency_thousands=None,
                source_reported_amount=Decimal(amount.replace(",", ""))
                if re.fullmatch(r"-?[\d,]+(?:\.\d+)?", amount)
                else None,
                source_amount_label="金額",
                source_guarantor=guarantor or None,
                source_subordination=subordinated or None,
                source_portfolio_date=filing["date"],
                source_report_date=None,
                source_fund_name=name,
                source_coverage="holdings_at_least_one_percent",
                source_read_method="sitca_quarter_reported_investments_v1",
            )
        )
    if abs(sum(r["holding_weight_pct"] for r in rows) - Decimal(reported)) > Decimal(
        ".005"
    ) * (1 + len(rows)):
        raise ValueError(
            "SITCA holding weights and printed subtotal differ beyond rounding"
        )
    return rows


def holdings(raw, filing):
    rows = positions(*response_table(raw), filing)
    if not rows:
        raise ValueError("SITCA lacks a unique matching fund in the verified quarter")
    return rows
