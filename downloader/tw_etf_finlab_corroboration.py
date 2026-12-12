"""Compare ETF cash terms using the original FinLab owner's local observations.

This is a witness, not a publisher: no licensed rows enter a public source
artifact. Only already receipted exchange values can be retained on agreement.
"""

from datetime import date, datetime, time, timedelta, timezone
import hashlib
import math
from pathlib import Path
from zoneinfo import ZoneInfo

from stockagent.data.finlab_acquisition_contract import (
    UPSTREAM_CHECK_MODES,
    read_receipt_bound_source,
    safe_stem,
    utc_time,
)

DATASET = "tw_etf_dividend_events"
COLUMNS = ("symbol", "date", "公告年度", "收益分配基準日", "收益分配發放日", "收益分配金額(每1受益權單位)")


def _date(value):
    if isinstance(value, datetime) and value.tzinfo is None and value.time() == time():
        return value.date()
    if type(value) is date:
        return value
    raise ValueError("invalid ETF date field")


def _finlab_terms(records, *, start, target, years):
    result = {}
    for record in records:
        if record[COLUMNS[2]] not in years:
            continue
        day = _date(record[COLUMNS[1]])
        if not start <= day <= target:
            continue
        symbol = record[COLUMNS[0]]
        amount = record[COLUMNS[5]]
        if not isinstance(symbol, str) or not symbol or not symbol.isascii() or not symbol.isalnum() or symbol.upper() != symbol:
            raise ValueError("invalid normalized ETF code")
        if amount is not None and (isinstance(amount, bool) or not math.isfinite(amount) or amount <= 0):
            raise ValueError("invalid ETF cash amount")
        dates = tuple(_date(record[col]) if record[col] is not None else None for col in COLUMNS[3:5])
        terms = (*dates, amount)
        identity = (day, symbol)
        if identity in result and result[identity] != terms:
            raise ValueError("conflicting FinLab ETF observations")
        result[identity] = terms
    return result


def _request_fresh_check(root, *, after, now):
    from downloader.provider_priority import register
    from stockagent.data.finlab_gap_priority import pending_gap_requests

    expiry = after + timedelta(days=2)
    if not after <= now < expiry:
        return {"status": "outside_automatic_priority_window"}
    pending = pending_gap_requests(root, now=now, available={DATASET}).get(DATASET)
    if pending is not None and utc_time(pending["required_after_utc"]) >= after:
        return {"status": "pending_existing_owner", "request_id": pending["evidence_sha256"]}
    result = register(root, {"contract": "provider_priority_query_v1", "provider": "finlab",
        "reason": "當沖收盤權益備援：上市 ETF 官方年度報表未取得，核對當日結束後的同鍵條款",
        "created_at_utc": now.isoformat(), "expires_at_utc": expiry.isoformat(),
        "fresh_after_utc": after.isoformat(), "items": [DATASET]}, now=now)
    return {"status": result["items"][0]["state"], "request_id": result["request_id"]}


def corroborate_twse_etf_terms(root: Path, *, start: date, target: date,
                               exchange_rows: list[dict], required_twse_cash: set,
                               now: datetime | None = None) -> dict:
    """Prove all in-scope TWSE economics; neither overwrite nor infer any values."""
    now = now or datetime.now(timezone.utc)
    after = datetime.combine(target, time(13, 30), ZoneInfo("Asia/Taipei")).astimezone(timezone.utc)
    years = {target.year - 1, target.year}
    proof = {"contract": "twse_etf_retained_terms_finlab_corroboration_v1",
             "target_session": target.isoformat(), "required_check_after_utc": after.isoformat()}
    if now < after:
        return {**proof, "status": "market_close_not_elapsed"}
    try:
        source, receipt = read_receipt_bound_source(root, DATASET, root / "receipts" / f"{safe_stem(DATASET)}.json")
    except FileNotFoundError:
        source, receipt = None, {}
    except (ValueError, OSError, TypeError, KeyError):
        return {**proof, "status": "invalid_native_receipt"}
    checked = utc_time(receipt.get("source_checked_at_utc"))
    completed = utc_time(receipt.get("acquisition_completed_at_utc"))
    if checked is None or checked < after or receipt.get("source_check_mode") not in UPSTREAM_CHECK_MODES:
        try:
            return {**proof, **_request_fresh_check(root, after=after, now=now)}
        except (OSError, ValueError, KeyError, TypeError):
            return {**proof, "status": "native_priority_unavailable"}
    if checked > now or completed is None or not checked <= completed <= now or receipt.get("last_check_result") not in {"downloaded", "unchanged"}:
        return {**proof, "status": "invalid_native_observation"}

    official = {(row["date"], row["symbol"]): row for row in exchange_rows if start <= row["date"] <= target}
    twse = {(day, code) for (day, code), row in official.items() if row["market"] == "twse"
            and row["source_disclosure_year"] + 1911 in years}
    twse |= required_twse_cash
    if not twse or not twse <= official.keys():
        return {**proof, "status": "official_reference_gap", "missing_cash_event_count": len(twse - official.keys())}
    try:
        from stockagent.data.partitioned_parquet import read_table

        table = read_table(source, columns=list(COLUMNS))
        candidate = _finlab_terms(table.to_pylist(), start=start, target=target, years=years)
        with source.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != receipt["sha256"]:
                return {**proof, "status": "native_observation_changed"}
    except (ValueError, OSError, TypeError, KeyError):
        return {**proof, "status": "invalid_native_cash_terms"}

    missing = twse - candidate.keys()
    uncorroborated = candidate.keys() - official.keys()
    conflicts = {key for key in candidate.keys() & official.keys() if candidate[key] != (
        official[key]["record_date"], official[key]["cash_payment_date"], official[key]["cash_dividend_per_share"])}
    verified = not missing and not uncorroborated and not conflicts
    return {**proof, "status": "verified" if verified else "coverage_or_value_conflict",
            "source_checked_at_utc": checked.isoformat(), "source_sha256": receipt["sha256"],
            "expected_twse_events": len(twse), "missing_twse_events": len(missing),
            "unmatched_finlab_events": len(uncorroborated), "conflicting_events": len(conflicts),
            "uses_only_retained_public_values": True, "claim_historical_pit": False}
