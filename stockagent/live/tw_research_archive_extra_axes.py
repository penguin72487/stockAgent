"""Evidence-bound row clocks for historical owner-research datasets.

Does not use fetch/ingest times, query parameters, menus or filenames as observations.
The caller keeps its existing source axis when present. This fallback only admits
named native columns on the verified logical tables; it has no I/O or cache files.
"""
from __future__ import annotations

from datetime import date, datetime
from functools import lru_cache
import re


# Native TEJ table ID -> its literal key field and the represented calendar grain.
# In particular Smart Wizard prints a full last trading date for its monthly
# YYYYMM / Data YYMM keys (downloader.tej_period_keys.HEADER_CONTRACTS). The
# international index's YYMM instead has multiple genuinely different days
# within a month. A current master may have a YYMM header but no history key.
_TEJ_GROUPS = {
    ("Adjusted Date", "day"): (
        "117392c87504f94e71a04d01"
    ),
    ("Adjustment Date", "day"): (
        "838a2924aa6e341e5f8f7160"
    ),
    ("Buying Day", "day"): (
        "484729a65920a87a5188686c"
    ),
    ("Data Date", "day"): (
        "27bbb2eb499acd70451201f5 474e2d43af6b24dfc23315a5 5fd77312a19c34ce922d6ea7 "
        "663daeefa40725e1ab862bf9 93bd713b9d7f41d58b6a3426 9854cf2fc73caab4a6ce0572"
    ),
    ("Data YYMM", "month"): (
        "00061bb1b0930d44adb6781c 08bf83e1b24c2704cd8cea24 0eee0b581835e334b10646ff "
        "11c11b6fbd79820f58688459 17a2719335e8a395c310da24 17e9aea21b23da61eea782c0 "
        "288edd6896dc61d28024e6a8 43cd1dd56b0ffaa8fc6a9f9e 4c1e50f03663e378b304be22 "
        "4c5eabcf54bcae8bb865f6a1 513214e308b4b46a210642f8 525b3ab8a3dc287db0f67b14 "
        "534578f88f5e0821304cf131 58c74342a0dd8b47eb67eb88 5d2e015cf1aa2d255a5ac868 "
        "5e6ff4665b55fcdc3946157a 674054bf2732f7d1506ae48b 805c216a944525ae84bd0f9a "
        "88f8091e1b5a09c22383b207 901b7670a7fdda7b23ef5d8e"
    ),
    ("Date of Dir. Meeting", "day"): (
        "976c50d566d25f706a245b84"
    ),
    ("Date_Meeting", "day"): (
        "0b63ea2d33354047b4f9807a"
    ),
    ("Dividends-Cash-Distri.-Year", "year"): (
        "35aafb4e2cfd08d0d55b4497"
    ),
    ("EX_DIV_D", "day"): (
        "7cc5a9651b5a8160dfdb09d1"
    ),
    ("Ex_Date(Cash Div.)", "day"): (
        "501ec9b3c23160cea6e24694 bf234305683758cffca8d788"
    ),
    ("FS_YM", "month"): (
        "4037962f9600342f05862f8f a07ae01606fac9be39296eef"
    ),
    ("Payment Date", "day"): (
        "4a9670ba81276164ee67e8bd"
    ),
    ("Suspended Date_Begin", "day"): (
        "0be66e50ef36b4318ce84d78"
    ),
    ("YYMM", "day"): (
        "4b9bc46bbe4025593d9d85e4"
    ),
    ("YYMM", "month"): (
        "0d0e4d57bd8d54a8966d7211 1ce85fe88146178ef66bed68 2d410b1adb3f500866356c42 "
        "34388299b5ebfb32c99f50de"
    ),
    ("YYMMDD", "day"): (
        "173bd9bb467036c4dc377f0e 2bc528eae18becfe38d08428 32ff469d085515252136737d "
        "5908ef1a2f21c7f01139d1bb 8a3aef8fdfdc5aaecdfe5e76"
    ),
    ("YYYYMM", "month"): (
        "05348ba9758e731cc2414883 0939643cc35a4134a796b15f 0c05c42848b1b2688dba7005 "
        "14276b0d2bbb5d3d2bfb563e 1bfb98ae22091b5c92e5bdb6 1e3227ab83b5ab3320a74c8f "
        "20c44258eb187f62176188de 228f0bb5dd96fe0be1542af4 289992a3bfb0b30e2ea028e7 "
        "3382d33ca29862ca928ea448 39c9f22cabbcf87d3b63f1d3 3e4219f3f63097dcf25072fc "
        "40f3bf594330619106896e91 44690273b5b6a2451115736d 45a16a72468e8c29f70c0d0e "
        "4c805e1ecfa23d8cc6739863 4eb32ef1f8579abaadaf51f4 555d951da54f172076e0a9f6 "
        "56d4bd121177cbc6ccf295c2 5c35fd06036b2a5c2f40192a 6fb9e30fe38a34ddc01927bd "
        "70ffa696e6cfee492b3b7a6f 769153fb8121a673a50abe0d 779fe9166d97abb664d4157f "
        "890fb199f3bb6ddb5cbdacd8 8b8d48177c03ebefe567ed79 8db63f64357f1436350c7c76 "
        "90a341ee943f17c9ffeb3294 925d5df9ea05777279b1b45a 94741051b698f2431e39f55f "
        "9f03f1bad7daf26b21fba414 a529da32ee65c6295c198edd"
    ),
}
_TEJ = {
    "tej:desktop:" + table: (col, grain)
    for (col, grain), ids in _TEJ_GROUPS.items() for table in ids.split()
}

# These labels reflect the source's row, not a universally comparable
# publication time. News date_raw is the provider's declared metadata date,
# NOT a verified publication or a point-in-time acquisition timestamp.
_SINGLE = {
    "news:manifest:metadata_observations": ("date_raw", "declared"),
    "physical:etf:issuer-holdings": ("as_of_date", "day"),
    "physical:etf:issuer-reserves": ("snapshot_at_utc", "utc"),
    "physical:taifex-rules:announcements": ("published_date", "day"),
    "physical:tw-options:settlement": ("settlement_date", "day"),
    "tw-public:cbc_overnight_official_pages": ("subject_date", "day"),
    "tw-public:cbc_usdtwd_annual_pages": ("subject_date", "day"),
    "tw-public:provisional_macro_feature_events": ("subject_period", "period"),
    **_TEJ,
}
# Independently shaped native members of one physical family. Their normalized
# UTC midnights denote dates (CFTC report day / Wikimedia daily page views),
# not midnight publication instants or assumed_available_at_utc.
_CRYPTO = "physical:crypto-public:normalized"
_CRYPTO_DAYS = ("report_date_as_yyyy_mm_dd", "event_date_utc")
_TEJ_DATE = re.compile(r"(\d{4})([-/])(\d{2})\2(\d{2})\Z")
_YM = re.compile(r"(\d{4})[-/]?(\d{2})\Z")
_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_RSS_DATE = re.compile(
    r"(Mon|Tue|Wed|Thu|Fri|Sat|Sun), (?:0?[1-9]|[12]\d|3[01]) "
    r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) [0-9]{4} "
    r"(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d [+-](?:[01]\d|2[0-3])[0-5]\d\Z"
)


def additional_time_columns(dataset, names):
    """Return one observed literal field, or None when this fallback cannot decide."""
    rule = _SINGLE.get(dataset)
    if rule is not None:
        return (rule[0],) if rule[0] in names else None
    if dataset == _CRYPTO:
        present = tuple(col for col in _CRYPTO_DAYS if col in names)
        return present if len(present) == 1 else None
    return None


def _spelling(v):
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if type(v) is int and 0 < v <= 99_999_999:
        return str(v)
    return v.strip() if isinstance(v, str) and len(v) <= 48 else ""


@lru_cache(maxsize=4096)
def _decode(raw, role):
    from .tw_research_history_profile import native_time

    if not raw:
        return None
    # Check full displayed dates before taking their year/month; an invalid
    # February 31 must not become an apparently valid February observation.
    if role in {"month", "year", "day"}:
        try:
            full = _TEJ_DATE.fullmatch(raw)
            if full:
                d = date(int(full[1]), int(full[3]), int(full[4]))
            elif len(raw) == 8 and raw.isascii() and raw.isdigit():
                d = date.fromisoformat(raw)
            else:
                d = None
            if d:
                if role == "month":
                    return native_time(d.isoformat()[:7])
                if role == "year":
                    return native_time(str(d.year), field="year")
                return native_time(d)
            if role == "month" and (m := _YM.fullmatch(raw)):
                return native_time(f"{m[1]}-M{m[2]}")
            if role == "year" and re.fullmatch(r"\d{4}", raw):
                return native_time(raw, field="year")
        except (ValueError, OverflowError):
            return None
        return None
    if role in {"crypto_day", "utc"}:
        # Archive UTC timestamps must carry a real timezone. CFTC native source
        # stores a timezone-less midnight *date label*, not an actual UTC tick.
        t = native_time(raw)
        if t is None:
            return None
        if role == "utc":
            if t[3] != "timestamp":
                return None
            try:
                dt = datetime.fromisoformat(raw)
                if dt.utcoffset() is None or dt.utcoffset().total_seconds() != 0:
                    return None
            except (ValueError, OverflowError):
                return None
            return t
        if t[3] == "day":
            return t
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]00:00:00(?:\.0{1,9})?(?:Z|\+00:00)?", raw):
            return None
        return t[0], t[0], "", "day"
    if role == "period":
        t = native_time(raw)
        return t if t and t[3] in {"month", "quarter", "day"} else None
    # Preserve the exact precision of the declared source metadata date, even
    # if timezone is unknown; exclude numeric join-keys and synthetic periods.
    if m := _RSS_DATE.fullmatch(raw):
        from email.utils import parsedate_to_datetime

        try:
            dt = parsedate_to_datetime(raw)
        except (ValueError, OverflowError):
            return None
        if m[1] != _WEEKDAYS[dt.weekday()]:
            return None
        # RFC -0000 denotes an unknown local timezone; the stdlib correctly
        # returns a naive datetime. Do not invent an offset for that case.
        return native_time(dt)
    t = native_time(raw) if not raw.isdecimal() else None
    return t if t and t[3] in {"day", "timestamp"} else None


def additional_observation(row, cols, *, dataset):
    """Only decode a previously admitted native field; invalid/missing stays None."""
    if not cols or len(cols) != 1:
        return None
    field = cols[0]
    if dataset == _CRYPTO and field in _CRYPTO_DAYS:
        role = "crypto_day"
    else:
        rule = _SINGLE.get(dataset)
        if rule is None or field != rule[0]:
            return None
        role = rule[1]
    return _decode(_spelling(row.get(field)), role)
