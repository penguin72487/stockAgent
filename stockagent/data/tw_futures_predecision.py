"""Check sealed cash windows before attempting a prospective futures replay.

Only dates are read from the later calendar. Feature data, source hashes and
cutoff timestamps must belong to the previously captured generation. A clear
result is a necessary condition only; the full portable seal remains required.
"""
from __future__ import annotations

from bisect import bisect_left
from datetime import datetime
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo


def predecision_issues(data: Path, calendar, decisions, clocks, request, *, lookback=32):
    if lookback <= 0 or list(calendar) != sorted(set(calendar)):
        raise ValueError("invalid reference calendar")
    if list(decisions) != sorted(set(decisions)):
        raise ValueError("decision calendar must be strictly increasing")
    issues = {}
    zone = ZoneInfo("Asia/Taipei")
    archives = {}
    for day in decisions:
        end = bisect_left(calendar, day)
        # A newly closed cash panel may still be pending. In that case
        # there is no independent date axis on which to claim completeness.
        if end < lookback or end >= len(calendar) or calendar[end] != day:
            issues[day] = {"reason": "reference_calendar_pending"}
            continue
        required = calendar[end-lookback:end]
        for clock in clocks:
            key = f"{day}/{clock}"
            path = data/"predecision"/day/(clock+".json")
            if not path.is_file():
                issues[key] = {"reason": "receipt_missing"}
                continue
            item = json.loads(path.read_bytes())
            bound = datetime.fromisoformat(day+"T"+clock[:2]+":"+clock[2:]).replace(tzinfo=zone)
            begin = datetime.fromisoformat(item["observed_at"])
            done = datetime.fromisoformat(item["cash_payload_verified_at"])
            if (item["request"] != request or begin.tzinfo is None or done.tzinfo is None
                    or datetime.fromisoformat(item["decision_cutoff"]) != bound
                    or begin.astimezone(zone).date() != bound.date() or not begin <= done <= bound):
                issues[key] = {"reason":"unverified_cutoff"}
                continue
            window = item["cash_window"]
            digest = window["files"]["factorized_manifest.json"]
            if (len(digest)!=64 or set(digest)-set("0123456789abcdef")
                    or digest != item["cash_generation"]["sha256"]):
                raise ValueError("cash vintage differs from the decision receipt")
            obj = Path(window["objects"])/digest
            if obj not in archives:
                body = obj.read_bytes()
                if obj.is_symlink() or hashlib.sha256(body).hexdigest()!=digest:
                    raise ValueError("invalid predecision cash manifest")
                meta = json.loads(body)
                axis = meta["dates"]
                if meta["feature_lag"]!=1 or not axis or axis!=sorted(set(axis)):
                    raise ValueError("invalid captured cash calendar")
                archives[obj] = axis
            axis = archives[obj]
            first = window["first_row"]
            if (type(first) is not int or not 0<=first<len(axis) or axis[-1]>=day
                    or axis[-1]!=window["base"]["through"] or axis[-1]!=item["last_cash_feature_date"]):
                issues[key] = {"reason":"invalid_cash_window"}
                continue
            absent = sorted(set(required)-set(axis[first:]))
            if absent:
                issues[key] = {"reason":"missing_predecision_dates","dates":absent}
    return issues
