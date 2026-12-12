"""Personal, post-close TXO research from the collector's original option chains.

An OI count is not a trade. Model sensitivities use settlement marks and a
same-strike synthetic forward, never an alleged synchronous executable quote.
"""

from __future__ import annotations

from bisect import bisect_right
import csv
from datetime import date, datetime, time
from decimal import Decimal
from functools import lru_cache
import hashlib
import io
import json
import math
from pathlib import Path
import re
import zipfile

from .tw_research_macro import _clock, _stat, _TW
from .tw_research_market_sources import _iso

CONTRACT = "taifex_txo_official_daily_oi_black76_settlement_zero_rate_v1"
MODEL = "black76_settlement_put_call_parity_zero_rate_v1"
URL = "https://www.taifex.com.tw/cht/3/optDailyMarketReport"
_HASH = re.compile(r"[0-9a-f]{64}")
_SERIES = re.compile(r"[0-9]{4}(?:0[1-9]|1[012])(?:[WF][1-5])?")
_MAX = 192 * 1024**2
_UNITS = {
    "iv_pct": "年化 %",
    "delta": "權利金點／合成遠期點",
    "gamma": "權利金點／合成遠期點²",
    "theta": "權利金點／日",
    "vega": "權利金點／年化波動率增加 1 百分點",
    "rho": "權利金點／年利率增加 1 百分點（遠期與波動率固定）",
    "strike": "指數點",
    "settlement": "結算點",
    "forward": "合成遠期點",
    "open_interest": "口",
    "payout_points_contracts": "內含價值點 × 口（非新臺幣）",
}
_FIELDS = {
    "date": "原生交易日",
    "product": "商品",
    "session": "原生盤別",
    "series": "到期系列",
    "expiry": "契約到期日",
    "strike": "履約價",
    "right": "買權 C／賣權 P",
    "settlement": "官方結算點",
    "open_interest": "官方未平倉量",
    "forward": "同履價合成遠期",
    "iv_pct": "模型隱含波動率",
    "delta": "模型 Delta",
    "gamma": "模型 Gamma",
    "theta": "模型 Theta",
    "vega": "模型 Vega",
    "rho": "固定遠期模型 Rho",
    "reason": "未計算原因",
}


def _shell():
    return {
        "key": "options_analytics",
        "label": "臺指選擇權｜結算敏感度與未平倉分布",
        "contract": CONTRACT,
        "access": "owner_only",
        "read_only": True,
        "status": "not_observed",
        "source_label": "臺灣期貨交易所｜臺指選日行情原報表",
        "source_url": URL,
        "grain": "交易日 × TXO 一般盤 × 到期系列 × 履約價 × 買賣權",
        "units": dict(_UNITS),
        "columns": [
            {"key": k, "label": label, "unit": _UNITS.get(k, "")}
            for k, label in _FIELDS.items()
        ],
        "model": MODEL,
        "assumptions": {
            "interest_rate": 0.0,
            "rate_basis": "固定零利率的敏感度情境，非實際利率",
            "forward_basis": "同日同盤同到期同履約價結算價之買賣權平價 F = K + C − P；不是觀測期貨成交",
            "premium_basis": "官方結算價，非最後成交或可執行報價。敏感度在固定其他輸入的條件下求偏微分，並非重新調校曲面後的價格變化。",
            "time_basis": "ACT/365F，用契約到期日與交易日的日數差；不估當日到期的盤中剩餘時間",
            "rho_basis": "固定合成遠期與 IV，僅折現敏感度；非現貨 Rho",
        },
        "note": "最大痛點比較原報表所列履約價，為雙邊未平倉的到期內含價值最低點，同值全數保留。不是實際強平、帳戶資料或價格預測。缺邊、缺量、重複列不補零。",
        "rows": [],
        "days": [],
        "series": [],
        "next_cursor": None,
        "coverage": {
            "source_start": None,
            "source_end": None,
            "page_start": None,
            "page_end": None,
            "complete": False,
            "basis": "下載器原件外框，不宣稱全部市場或每一日完整",
        },
    }


def _doc(path):
    if path.resolve(strict=True) != path or path.stat().st_size > 512 * 1024:
        raise ValueError("redirected or oversized source head")
    sig = _stat(path)
    data = path.read_bytes()
    if _stat(path) != sig:
        raise ValueError("source head changed")
    return json.loads(data), hashlib.sha256(data).hexdigest(), sig


@lru_cache(maxsize=40)
def _verify_file(path, sig, sha):
    if (
        not _HASH.fullmatch(str(sha))
        or path.resolve(strict=True) != path
        or not 0 < sig[2] <= _MAX
    ):
        raise ValueError("invalid original receipt")
    with path.open("rb") as stream:
        if (
            hashlib.file_digest(stream, "sha256").hexdigest() != sha
            or _stat(path) != sig
        ):
            raise ValueError("original hash mismatch")


def _plan(root, rec):
    base = root / "raw"
    if (
        rec.get("contract") != "taifex_option_verified_original_receipts_v1"
        or rec.get("status") != "verified_original_receipts"
        or not isinstance(rec.get("source_receipts"), list)
        or len(rec["source_receipts"]) != rec.get("verified_receipt_count")
    ):
        raise ValueError("unadmitted source inventory")
    chunks = []
    for r in rec["source_receipts"]:
        p = Path(r["path"])
        sha = r["sha256"]
        size = r["bytes"]
        if (
            not _HASH.fullmatch(str(sha))
            or type(size) is not int
            or not 0 < size <= _MAX
        ):
            raise ValueError("source receipt")
        m = re.fullmatch(r"(\d{4}-\d\d-\d\d)_(\d{4}-\d\d-\d\d)_TXO\.csv", p.name)
        y = re.fullmatch(r"(\d{4})_opt\.zip", p.name)
        if m and p.parent == base / "ranges":
            a, b = _iso(m[1]), _iso(m[2])
            chunks.append((a, b, p, size, sha))
        elif y and p.parent == base / "annual":
            yr = int(y[1])
            chunks.append((date(yr, 1, 1), date(yr, 12, 31), p, size, sha))
        else:
            raise ValueError("unregistered option archive")
    chunks.sort()
    if (
        not chunks
        or any(a > b for a, b, *_ in chunks)
        or any(chunks[i][0] <= chunks[i - 1][1] for i in range(1, len(chunks)))
    ):
        raise ValueError("ambiguous native day ownership")
    return chunks


@lru_cache(maxsize=30)
def _members(path, sig, sha):
    _verify_file(path, sig, sha)
    with zipfile.ZipFile(path) as z:
        names = [v.filename for v in z.infolist()]
        parts = []
        for v in z.infolist():
            m = re.fullmatch(r"(\d{4})_opt(?:_(\d{1,2}))?\.csv", v.filename, re.I)
            if (
                not m
                or m[1] != path.name[:4]
                or v.file_size > _MAX
                or v.file_size <= 0
                or v.flag_bits & 1
            ):
                raise ValueError("unrecognized annual archive member")
            mon = int(m[2] or 0)
            if not 0 <= mon <= 12:
                raise ValueError("invalid native month")
            parts.append((mon, v.filename))
        if (
            len(set(names)) != len(names)
            or len({m for m, _ in parts}) != len(parts)
            or (len(parts) > 1 and any(not m for m, _ in parts))
        ):
            raise ValueError("ambiguous original member")
    return tuple(sorted(parts, reverse=True))


@lru_cache(maxsize=2)
def _page_index(path, sig, sha, member):
    """Keep at most two raw member slices. No global historical decode or file writes."""
    _verify_file(path, sig, sha)
    if member:
        with zipfile.ZipFile(path) as z:
            body = z.read(member)
    else:
        body = path.read_bytes()
    if _stat(path) != sig or len(body) > _MAX:
        raise ValueError("changed or oversized original")
    stream = io.BytesIO(body)
    header = stream.readline()
    try:
        h = header.decode("utf-8-sig")
        codec = "utf-8-sig"
    except UnicodeDecodeError:
        h = header.decode("cp950")
        codec = "cp950"
    fields = next(csv.reader([h]))
    req = (
        "交易日期",
        "契約",
        "到期月份(週別)",
        "履約價",
        "買賣權",
        "結算價",
        "未沖銷契約數",
    )
    if fields[:2] != list(req[:2]) or any(fields.count(k) != 1 for k in req):
        raise ValueError("unknown primary columns")
    groups = {}
    labels = {}
    for line in stream:
        cells = line.split(b",", 2)
        if len(cells) < 3 or cells[1].strip() != b"TXO":
            continue
        raw = cells[0].strip()
        if raw not in labels:
            if not re.fullmatch(rb"\d{4}/\d{1,2}/\d{1,2}", raw):
                raise ValueError("unrecognized original date")
            labels[raw] = date(*map(int, raw.split(b"/"))).isoformat()
        d = labels[raw]
        groups.setdefault(d, bytearray()).extend(line)
    return fields, codec, groups


@lru_cache(maxsize=2)
def _final_dates(path, sig, sha, lo, hi, url):
    from scripts.download_taifex_final_settlement_history import (
        parse_taifex_txo_final_settlement_html,
    )

    _verify_file(path, sig, sha)
    frame = parse_taifex_txo_final_settlement_html(
        path.read_bytes(),
        start_date=_iso(lo),
        end_date=_iso(hi),
        source_file=str(path),
        source_sha256=sha,
        source_url=url,
    )
    if _stat(path) != sig:
        raise ValueError("changed final settlement table")
    out = {}
    for s, d in frame.select("option_series", "settlement_date").iter_rows():
        if s in out:
            raise ValueError("ambiguous historical expiry")
        out[s] = d.isoformat()
    return out


def _calendar(root, cutoff):
    file = root / "manifest_final_settlement.json"
    if not file.is_file():
        return {}, None, None, None
    d, fingerprint, head = _doc(file)
    at = _clock(d.get("generated_at_utc"))
    if not at or at > cutoff:
        return {}, "not_yet_known:" + fingerprint, head, None
    raw = d.get("raw_receipt") or {}
    sha = raw.get("sha256")
    p = Path(str(raw.get("path", "")))
    url = str(d.get("query_url", ""))
    if (
        d.get("status") != "complete"
        or d.get("product") != "TXO"
        or not _HASH.fullmatch(str(sha))
        or p
        != root / "service_raw/final_settlement/objects" / sha[:2] / (sha + ".html")
        or d.get("official_page") != "https://www.taifex.com.tw/cht/5/optIndxFSP"
        or not url.startswith(
            "https://www.taifex.com.tw/cht/5/optIndxFSP?commodityIds=2&"
        )
        or p.resolve(strict=True) != p
        or raw.get("bytes") != p.stat().st_size
    ):
        raise ValueError("invalid official expiry receipt")
    return (
        _final_dates(
            p, _stat(p), sha, d["requested_start_date"], d["requested_end_date"], url
        ),
        fingerprint,
        head,
        at,
    )


def _num(raw, *, count=False):
    s = str(raw).strip()
    if (
        not re.fullmatch(r"[0-9]+(?:\.[0-9]{1,6})?" if not count else r"[0-9]+", s)
        or len(s) > 16
    ):
        return None
    v = Decimal(s)
    return (int(v) if count else v) if v < 10**12 else None


def _sensitivities(f, k, t, p, right):
    from stockagent.research.taifex_volatility_models import black76_implied_volatility

    if t <= 0:
        return None, "到期日無日內時鐘"
    intrinsic = max(f - k, 0) if right == "C" else max(k - f, 0)
    if f <= 0 or k <= 0 or not intrinsic < p < (f if right == "C" else k):
        return None, "結算點無可辨識的正時間價值"
    sigma = black76_implied_volatility(
        forward=f, strike=k, years_to_expiry=t, price_points=p, option_right=right
    )
    if sigma is None or not 0.01 <= sigma <= 3:
        return None, "原模型正 IV 範圍內無解（1%～300%）"
    root = math.sqrt(t)
    d1 = (math.log(f / k) + sigma * sigma * t / 2) / (sigma * root)
    phi = math.exp(-d1 * d1 / 2) / math.sqrt(2 * math.pi)
    return {
        "iv_pct": sigma * 100,
        "delta": 0.5 * math.erfc(-d1 / math.sqrt(2)) - (right == "P"),
        "gamma": phi / (f * sigma * root),
        "theta": -f * phi * sigma / (2 * root * 365),
        "vega": f * phi * root / 100,
        "rho": -t * p / 100,
    }, None


def _pain(pairs, reason=None, *, payouts=None):
    if reason or not pairs or any(c is None or p is None for _, c, p in pairs):
        return {
            "status": "unavailable",
            "strikes": [],
            "payout_points_contracts": None,
            "reason": reason or "缺少雙邊明確未平倉數",
        }
    pts = sorted(pairs)
    initial = pts[0][0]
    prev = initial
    puts = sum(p for _, _, p in pts)
    calls = 0
    if not (puts or any(c for _, c, _ in pts)):
        return {
            "status": "not_observed",
            "strikes": [],
            "payout_points_contracts": None,
            "reason": "全系列未平倉為零，沒有可識別最低點",
        }
    cost = sum((k - initial) * p for k, _, p in pts)
    best = cost
    strikes = []
    for k, c, p in pts:
        cost += (k - prev) * (calls - puts)
        if payouts is not None:
            payouts[k] = float(cost)
        if cost < best:
            best = cost
            strikes = []
        if cost == best:
            strikes.append(float(k))
        calls += c
        puts -= p
        prev = k
    return {
        "status": "verified",
        "strikes": strikes,
        "payout_points_contracts": float(best),
        "reason": None,
    }


def _day(fields, codec, lines, day, settled, at, source_sha, calendar_at=None):
    groups = {}
    bad_day = False
    for raw in csv.reader(io.StringIO(lines.decode(codec))):
        r = dict(zip(fields, raw))
        if (
            r.get("契約", "").strip() != "TXO"
            or date(*map(int, r.get("交易日期", "").strip().split("/"))).isoformat()
            != day
        ):
            raise ValueError("original day fence")
        session = r.get("交易時段", "").strip()
        if session not in ("一般", ""):
            if session == "盤後":
                continue
            bad_day = True
            continue
        session = session or "原表未列盤別"
        series = r.get("到期月份(週別)", "").strip()
        if not _SERIES.fullmatch(series):
            bad_day = True
            continue
        group = groups.setdefault(
            (session, series),
            {"cells": {}, "dup": set(), "expiry": set(), "bad": False},
        )
        native = r.get("契約到期日", "").strip()
        if native not in ("", "-", "--"):
            try:
                if not re.fullmatch(r"\d{8}", native):
                    raise ValueError()
                group["expiry"].add(date.fromisoformat(native).isoformat())
            except ValueError:
                group["bad"] = True
        k = _num(r.get("履約價"))
        side = {"買權": "C", "賣權": "P"}.get(r.get("買賣權", "").strip())
        if not k or not side:
            group["bad"] = True
            continue
        coord = (k, side)
        cell = (_num(r.get("結算價")), _num(r.get("未沖銷契約數"), count=True))
        if coord in group["cells"]:
            group["dup"].add(coord)
        group["cells"][coord] = cell
    out = []
    rows = []
    for (session, series), g in sorted(groups.items()):
        native = g["expiry"]
        archived = settled.get(series)
        expiry = (
            next(iter(native))
            if len(native) == 1
            else (archived if not native else None)
        )
        basis = (
            "原生日報契約到期日"
            if native and expiry
            else ("官方最終結算日（回溯）" if expiry else "未取得日期")
        )
        if (native and archived and native != {archived}) or (expiry and expiry < day):
            g["bad"] = True
            expiry = None
            basis = "原生到期資料矛盾"
        broad_reason = (
            "原報欄位／系列衝突"
            if bad_day or g["bad"] or len(native) > 1
            else "無相符契約到期證據"
            if not expiry
            else "原報未明列盤別，不假設一般盤"
            if session != "一般"
            else None
        )
        pairs = []
        oi = []
        cells = g["cells"]
        dup = g["dup"]
        strikes = sorted({k for k, _ in cells})
        badside = False
        t = (_iso(expiry) - _iso(day)).days / 365 if expiry else None
        for k in strikes:
            cv, co = cells.get((k, "C"), (None, None))
            pv, po = cells.get((k, "P"), (None, None))
            if (k, "C") in dup:
                cv = co = None
            if (k, "P") in dup:
                pv = po = None
            if (k, "C") not in cells or (k, "P") not in cells:
                badside = True
            pairs.append((k, co, po))
            oi.append({"strike": float(k), "call_oi": co, "put_oi": po})
            f = (
                float(k + cv - pv)
                if cv is not None and pv is not None and k + cv - pv > 0
                else None
            )
            for right, v, count in (("C", cv, co), ("P", pv, po)):
                if (k, right) not in cells:
                    continue
                reason = broad_reason or (
                    "雙邊原始結算不足／重複" if f is None or v is None else None
                )
                metrics = None
                if not reason:
                    metrics, reason = _sensitivities(f, float(k), t, float(v), right)
                rows.append(
                    {
                        "date": day,
                        "product": "TXO",
                        "session": session,
                        "series": series,
                        "expiry": expiry,
                        "strike": float(k),
                        "right": right,
                        "open_interest": count,
                        "settlement": None if v is None else float(v),
                        "forward": f,
                        "reason": reason,
                        **(
                            metrics
                            or {
                                k: None
                                for k in (
                                    "iv_pct",
                                    "delta",
                                    "gamma",
                                    "theta",
                                    "vega",
                                    "rho",
                                )
                            }
                        ),
                    }
                )
        payouts = {}
        pain = _pain(
            pairs,
            broad_reason
            or ("重複契約列" if dup else "有履約價缺買權或賣權" if badside else None),
            payouts=payouts,
        )
        for point, k in zip(oi, strikes, strict=True):
            point["payout_points_contracts"] = payouts.get(k)
        out.append(
            {
                "series": series,
                "session": session,
                "expiry": expiry,
                "expiry_basis": basis,
                "observed_at": (
                    max(at, calendar_at)
                    if not native and expiry and calendar_at
                    else at
                ).isoformat(),
                "strikes": len(strikes),
                "oi_by_strike": oi,
                "max_pain": pain,
                "duplicate_coordinates": len(dup),
                "rows": len(cells),
            }
        )
    return {
        "date": day,
        "observed_at": max([at, *[_clock(g["observed_at"]) for g in out]]).isoformat(),
        "raw_observed_at": at.isoformat(),
        "source_sha256": source_sha,
        "expiries": out,
    }, rows


def build_option_analytics(
    repo,
    *,
    asof,
    start=None,
    end=None,
    now: datetime,
    cursor=None,
    owner=False,
    limit=1,
):
    out = _shell()
    selected = _iso(asof)
    hi = _iso(end) if end else selected
    lo = _iso(start) if start else None
    if (
        now.utcoffset() is None
        or selected > now.astimezone(_TW).date()
        or hi > selected
        or (lo and lo > hi)
        or type(limit) is not int
        or not 1 <= limit <= 5
    ):
        raise ValueError("invalid native chain window")
    if owner is not True:
        return {**out, "status": "restricted"}
    cutoff = min(now.astimezone(_TW), datetime.combine(selected, time.max, _TW))
    try:
        root = Path(repo).resolve(strict=True) / "data_tw_index_options_daily"
        head = root / "source_acquisition.json"
        rec, head_hash, hsig = _doc(head)
        stamp = _clock(rec.get("observed_at_utc"))
        if not stamp or stamp > cutoff:
            return {
                **out,
                "reason": "此觀察時點尚無可驗收的原檔清單（可用今天已知回顧）",
            }
        chunks = _plan(root, rec)
        try:
            exps, exp_sha, exp_head, cal_at = _calendar(root, cutoff)
            calendar_state = "available" if exps else "not_observed"
        except (ValueError, OSError, TypeError, KeyError):
            # A damaged optional retrospective table cannot erase an expiry
            # present in the original options report itself.
            exps, exp_sha, exp_head, calendar_state, cal_at = (
                {},
                "unverified",
                None,
                "unavailable",
                None,
            )
        rev = hashlib.sha256(
            str((head_hash, exp_sha, CONTRACT, asof, start, end)).encode()
        ).hexdigest()[:24]
        if cursor:
            m = re.fullmatch(r"o1~([0-9a-f]{24})~(\d{4}-\d\d-\d\d)", cursor)
            if not m:
                raise ValueError("invalid chain cursor")
            if m[1] != rev:
                return {
                    **out,
                    "status": "source_changed",
                    "reason": "restart_query_for_new_generation",
                }
            hi = min(hi, _iso(m[2]))
        out.update(source_revision=rev, observed_at=stamp.isoformat())
        out["coverage"]["historical_expiry_supplement"] = calendar_state
        out["coverage"].update(
            source_start=chunks[0][0].isoformat(), source_end=chunks[-1][1].isoformat()
        )
        chosen = []
        more = None
        used = []
        for a, b, path, size, sha in reversed(chunks):
            if a > hi or lo and b < lo:
                continue
            if path.resolve(strict=True) != path:
                raise ValueError("redirected options source")
            sig = _stat(path)
            used.append((path, sig))
            if sig[2] != size:
                raise ValueError("original size mismatch")
            members = (
                _members(path, sig, sha) if path.suffix == ".zip" else ((0, None),)
            )
            for month, member in members:
                if month and (
                    (hi.year == a.year and month > hi.month)
                    or (lo and lo.year == a.year and month < lo.month)
                ):
                    continue
                fields, codec, index = _page_index(path, sig, sha, member)
                if _stat(path) != sig:
                    raise ValueError("changed market archive")
                dates = sorted(index)
                stop = bisect_right(dates, hi.isoformat())
                for d in reversed(dates[:stop]):
                    if not a <= _iso(d) <= b or (month and int(d[5:7]) != month):
                        raise ValueError("native date outside source")
                    if datetime.combine(_iso(d), time(13, 45), _TW) > stamp:
                        raise ValueError(
                            "report acquired before the selected session closed"
                        )
                    if lo and d < lo.isoformat():
                        break
                    if len(chosen) >= limit:
                        more = d
                        break
                    chosen.append(
                        _day(fields, codec, index[d], d, exps, stamp, sha, cal_at)
                    )
                if more:
                    break
            if more:
                break
        for d, rr in reversed(chosen):
            out["days"].append(d)
            out["rows"].extend(rr)
        if more:
            out["next_cursor"] = f"o1~{rev}~{more}"
        if chosen:
            out["observed_at"] = max(
                _clock(d["observed_at"]) for d in out["days"]
            ).isoformat()
            out["coverage"].update(
                page_start=chosen[-1][0]["date"], page_end=chosen[0][0]["date"]
            )
            if out["rows"]:
                valid = sum(r["delta"] is not None for r in out["rows"])
                out["coverage"].update(
                    native_contract_rows=len(out["rows"]),
                    modelled_rows=valid,
                    unmodelled_rows=len(out["rows"]) - valid,
                )
                out["status"] = "verified" if valid else "partial"
        if (
            _stat(head) != hsig
            or any(_stat(p) != s for p, s in used)
            or (exp_head and _stat(root / "manifest_final_settlement.json") != exp_head)
        ):
            raise ValueError("source changed")
        return out
    except (
        ValueError,
        UnicodeError,
        KeyError,
        TypeError,
        OSError,
        zipfile.BadZipFile,
        csv.Error,
    ):
        return {
            **_shell(),
            "status": "unavailable",
            "reason": "原生來源、契約或版本未能驗證",
        }
