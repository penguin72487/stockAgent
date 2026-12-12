"""Free, public evidence of Taiwan index derivatives forced closes for the owner reader.

Each record is an adjudicated episode, not a matched exchange trade. Contract
groups are facts about closed positions; they never create additional episodes.
No network, personal account query, or market-data reconstruction runs here.
"""

from datetime import date, datetime, time
import json
from pathlib import Path
from zoneinfo import ZoneInfo

TAIPEI = ZoneInfo("Asia/Taipei")
JUDICIARY = "https://judgment.judicial.gov.tw/FJUD/"
FOI = "https://ods.foi.org.tw/"
INDEX = Path("artifacts/data_quality/tw_liquidation_index")

COLUMNS = (
    {"key": "date", "label": "沖銷日期"},
    {"key": "product", "label": "商品"},
    {"key": "position", "label": "被沖銷部位"},
    {"key": "quantity", "label": "確認成交", "unit": "口", "kind": "number", "exact": True},
    {"key": "time_note", "label": "來源所載沖銷時間（臺北）"},
    {"key": "fill_price", "label": "逐筆成交價", "unit": "點", "kind": "number", "exact": True},
    {"key": "price_detail", "label": "來源所載分筆價格"},
    {"key": "label", "label": "核對依據"},
    {"key": "decision_date", "label": "裁判／評議決定日"},
)

CHANNELS = (
    (
        "公開裁判與金融消費評議書", "可驗證個案",
        "只收錄裁判或評議確認為代沖銷、且能辨識臺指商品與口數的紀錄。當事人單方主張不列入。",
        (("司法院裁判書查詢", JUDICIARY + "default.aspx"), ("金融消費評議書查詢", FOI)),
    ),
    (
        "政府開放資料與期交所免費行情", "不能辨認哪些成交是強平",
        "公開逐筆只有行情；未平倉、最大痛點、到期結算與夜盤豁免清單，都不等於實際代沖銷。",
        (("期貨逐筆欄位", "https://data.gov.tw/dataset/20668"),
         ("選擇權免費逐筆", "https://www.taifex.com.tw/cht/3/dlOptPrevious30DaysSalesData"),
         ("夜盤豁免清單欄位", "https://data.gov.tw/dataset/170553")),
    ),
    (
        "本人已有的期貨商通知與成交明細", "只能證明本人交易；本頁未接入",
        "須將明確記載代沖銷的通知連到實際成交。僅有追繳通知或平倉標記不足；本站不查詢個人帳戶。",
        (),
    ),
)


def build_liquidation_observations(
    *, repo: Path, asof: str, start: str | None, end: str, now: datetime
) -> dict:
    """Filter by execution session separately from when evidence was verified."""
    cutoff = min(now.astimezone(TAIPEI), datetime.combine(date.fromisoformat(asof), time.max, TAIPEI))
    try:
        data = json.loads((repo/INDEX/"published.json").read_bytes())
        if data["schema"]!="tw_liquidation_events_v1" or not isinstance(data["rows"],list):
            raise ValueError("invalid adjudicated evidence index")
        known = [r for r in data["rows"] if datetime.fromisoformat(r["observed_at"]) <= cutoff]
        available = True
    except (OSError, ValueError, TypeError, KeyError):
        known, available = [], False
    try:
        sync = json.loads((repo/INDEX/"status.json").read_bytes())
        # Explicit allow-list: never forward raw worker diagnostics or credentials.
        recent = {
            "checked_at":sync["checked_at"],
            "sources":{k:sync[k]["status"] for k in ("foi","judicial_delta","judicial_archives")},
            "foi_edition":sync["foi"].get("edition"),
            "unadmitted_documents":sync["counts"]["unadmitted_documents"],
            "months_pending":sync["judicial_archives"].get("months_pending"),
        }
    except (OSError, ValueError, TypeError, KeyError):
        recent = None
    selected = [r for r in known if (not start or start <= r["date"]) and r["date"] <= end]
    coverage = {"basis": "期間依沖銷日期篩選；起訖只代表所錄個案的日期，不代表中間每一天都有資料。"}
    for prefix, cases in (("source", known), ("page", selected)):
        if cases:
            dates = [case["date"] for case in cases]
            coverage.update({f"{prefix}_start": min(dates), f"{prefix}_end": max(dates)})
    return {
        "status": "partial" if selected else "not_observed" if available else "unavailable",
        "event_count": len({r["case_key"] for r in selected}), "sync": recent,
        "grain": "免費公開個案（非逐筆、非全市場）",
        "origin": {"label": "資料來源：公開裁判書與金融消費評議書"},
        "market_wide": {
            "status": "unavailable",
            "note": "未找到可核對的免費全市場強平成交明細或逐日總量；缺資料不代表 0 口。",
        },
        "case_note": (
            "口數按個案、商品分列，不是成交筆數。未揭露逐筆成交價就留白；有分筆證據則逐價列示，不混用履約價、均價或行情。"
            if selected else
            "來源核對索引尚不可用，不能判定所選期間是否有個案。" if not available else
            "所選期間沒有可核對的公開個案。" if known else
            "此觀察時點尚無已核對的公開個案；可以使用目前資料回顧歷史。"
        ),
        "coverage": coverage, "columns": [dict(column) for column in COLUMNS],
        "rows": selected,
        "channels": [
            {"label": label, "status": status, "note": note,
             "links": [{"label": title, "url": url} for title, url in links]}
            for label, status, note, links in CHANNELS
        ],
    }
