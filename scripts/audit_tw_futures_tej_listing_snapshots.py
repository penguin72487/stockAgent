#!/usr/bin/env python3
"""Audit omitted futures' first observations against retained TEJ snapshots.

Current vendor snapshots are retrospective evidence, not point-in-time listing
permissions, executable prices, or a training admission. Original preview
cells, native receipts, and materialized rows must agree before counting them.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
import json
from pathlib import Path
import sqlite3

import polars as pl

from downloader.artifact_io import atomic_write_json, atomic_write_parquet, sha256_file


TABLE_ID = "1bea200ec21f8f1a39056861"
TABLE_FIELDS = ("Future Code", "Listed Date", "Expiration Moon", "Trade Date_End")
NO_VALUE = {"", "(null)", "null", "none", "-"}


def safe_source(root: Path, relative: str) -> Path:
    path = Path(relative)
    resolved = (root / path).resolve()
    if path.is_absolute() or not resolved.is_relative_to(root.resolve()) or not resolved.is_file():
        raise ValueError("source path is absent or escapes its owner")
    return resolved


def parse_date(value: object) -> date | None:
    text = str(value or "").strip()
    if text.lower() in NO_VALUE:
        return None
    try:
        return date.fromisoformat(text.replace("/", "-"))
    except ValueError:
        return None


def snapshot_rows(receipt: dict, raw: dict, frame: pl.DataFrame) -> list[dict]:
    """Prove the compared vendor cells against the retained preview grid."""
    if (receipt.get("provider") != "tej_smart_wizard"
            or receipt.get("table_id") != TABLE_ID
            or receipt.get("source_values_retained") is not True
            or receipt.get("date_axis") != "observed_source_snapshot_no_historical_date_claim"
            or receipt.get("row_grain") != "native_company_current_snapshot_not_historical_observation"
            or raw.get("task_id") != receipt.get("task_id")
            or raw.get("table") != "Future Attribute"):
        raise ValueError("unsupported native snapshot identity")
    if receipt.get("source_outcome") == "explicit_empty_scope":
        expected = {"capture_method": "owned_vendor_empty_dialog",
                    "source_outcome": "explicit_empty_scope",
                    "empty_acknowledgement_contract": "normal_ok_control_notification_no_foreground_v1"}
        ownership = receipt.get("empty_dialog_ownership_contract")
        if (receipt.get("exported_rows") != 0 or frame.height != 0
                or ownership not in {"exact_owned_modal_v1", "unique_same_thread_ownerless_modal_v1"}
                or raw.get("empty_dialog_ownership_contract") != ownership
                or any(receipt.get(key) != value or raw.get(key) != value for key, value in expected.items())):
            raise ValueError("unverified empty snapshot scope")
        return []
    if raw.get("capture_method") != "native_msaa_preview_full":
        raise ValueError("unsupported native snapshot capture")
    cells = raw.get("cells")
    if not isinstance(cells, list) or not cells or not isinstance(cells[0], list):
        raise ValueError("missing source preview")
    header = cells[0]
    if len(set(header)) != len(header) or any(field not in header for field in TABLE_FIELDS):
        raise ValueError("ambiguous source headers")
    if (len(cells) - 1 != receipt.get("exported_rows")
            or frame.height != receipt.get("exported_rows")
            or not set(TABLE_FIELDS + ("_query_symbol", "_snapshot_observed_at_utc")).issubset(frame.columns)):
        raise ValueError("native row count or columns disagree")
    native = {}
    for values in cells[1:]:
        if not isinstance(values, list) or len(values) != len(header):
            raise ValueError("invalid source grid row")
        row = dict(zip(header, values, strict=True))
        key = str(row["Future Code"]).split(maxsplit=1)[0]
        if not key or key in native:
            raise ValueError("ambiguous native contract key")
        native[key] = row
    output = []
    seen = set()
    for row in frame.select(*TABLE_FIELDS, "_query_symbol", "_snapshot_observed_at_utc").iter_rows(named=True):
        key = row["_query_symbol"]
        if (key in seen or key not in native
                or row["_snapshot_observed_at_utc"] != receipt.get("observed_at_utc")
                or any(row[field] != native[key][field] for field in TABLE_FIELDS)):
            raise ValueError("original preview and parquet differ")
        seen.add(key)
        output.append({"symbol": key, "listed": parse_date(row["Listed Date"]),
                       "month": str(row["Expiration Moon"]).strip(),
                       "trade_end": parse_date(row["Trade Date_End"]),
                       "task_id": receipt["task_id"]})
    if seen != set(native):
        raise ValueError("source preview has unmatched rows")
    return output


def compare_first_observation(row: dict, values: list[dict]) -> str:
    """Keep missing, conflicting, and after-observation claims distinct."""
    if not values:
        return "vendor_symbol_not_observed"
    dates = {entry["listed"] for entry in values}
    months = {entry["month"] for entry in values}
    if len(dates) != 1 or len(months) != 1:
        return "vendor_snapshot_conflict"
    listed = next(iter(dates))
    expected_month = row["contract"][:4] + "/" + row["contract"][4:]
    if listed is None or months != {expected_month}:
        return "vendor_date_or_month_unknown"
    if listed == row["date"]:
        return "listed_on_first_observation"
    if listed < row["date"]:
        return "listed_before_first_observation"
    return "listed_after_first_observation_conflict"


def listing_record(row: dict, values: dict, *, product_aliases: dict | None = None) -> dict:
    """Resolve only native full symbols; never strip a legal generation key."""
    product,contract=row['product'],row['contract']
    aliases={product,*(root for root,official in (product_aliases or {}).items() if official==product)}
    source_rows=[]
    for alias in sorted(aliases):
        symbol=alias+contract
        for native in values.get(symbol,[]):
            item=dict(native)
            # Some native Expiration Moon cells retain YYYY/MM only. The
            # independently verified Future Code still carries the exact Wn.
            if len(contract)>6 and native['symbol']==symbol:
                base=contract[:4]+'/'+contract[4:6]
                if item['month'] in {base,base+contract[6:],base+' '+contract[6:]}:
                    item['month']=base+contract[6:]
            source_rows.append(item)
    state=compare_first_observation(row,source_rows)
    return {'product':product,'contract':contract,'physical_contract':row['physical_contract'],
        'first_observed_date':row['date'],
        'vendor_listed_date':source_rows[0]['listed'] if source_rows else None,
        'listing_evidence_state':state,
        'vendor_source_task_ids':json.dumps(sorted({v['task_id'] for v in source_rows})),
        'vendor_source_symbols':json.dumps(sorted({v['symbol'] for v in source_rows}))}


def completed_tasks(db: sqlite3.Connection) -> list[tuple]:
    return db.execute("SELECT task_id, receipt_path, output_path, actual_rows FROM tasks "
                      "WHERE table_id=? AND kind='download' AND state='complete' ORDER BY task_id",
                      (TABLE_ID,)).fetchall()


def audit(workspace: Path, candidates: Path, candidate_report: Path, report: Path,
          *, listing_output: Path | None = None, physical_lifetimes: Path | None = None) -> dict:
    workspace = workspace.resolve()
    candidates, candidate_report, report = candidates.resolve(), candidate_report.resolve(), report.resolve()
    if (not candidates.is_relative_to(workspace / "data_tw_index_futures")
            or not candidate_report.is_relative_to(workspace / "artifacts/markets")
            or not report.is_relative_to(workspace / "artifacts/markets")
            or report.exists() or report.is_symlink()):
        raise ValueError("require existing workspace candidates and a new market report")
    source_report = json.loads(candidate_report.read_bytes())
    candidate_sha = sha256_file(candidates)
    if (source_report.get("contract") != "taifex_stock_future_2009_manual_schedule_candidates_v1"
            or source_report.get("data_sha256") != candidate_sha):
        raise ValueError("first-observation input differs from its report")
    panel = pl.read_parquet(candidates)
    if panel.is_empty() or panel.select("date", "physical_contract").is_duplicated().any():
        raise ValueError("first-observation axis is missing or duplicated")
    lifetime_panel=None
    extra_pins={}
    if physical_lifetimes is not None:
        if listing_output is None:
            raise ValueError('physical lifetime comparison requires a listing evidence output')
        physical_lifetimes=physical_lifetimes.resolve(strict=True)
        if not physical_lifetimes.is_relative_to(workspace/'data_tw_index_futures'):
            raise ValueError('canonical physical lifetime input required')
        extra_pins[str(physical_lifetimes.relative_to(workspace))]=sha256_file(physical_lifetimes)
        lifetime_panel=pl.read_parquet(physical_lifetimes).select('product','contract',
            pl.col('physical_instance').alias('physical_contract'),pl.col('first_observed_date').alias('date'))
        if lifetime_panel.select('date','physical_contract').is_duplicated().any():
            raise ValueError('physical lifetime identities are duplicated')
        alias_source=workspace/'stockagent/data/tw_futures_portfolio_daily.py'
        extra_pins[str(alias_source.relative_to(workspace))]=sha256_file(alias_source)
    tej = (workspace / "data_tej").resolve()
    db_path = tej / "queue.sqlite3"
    uri = db_path.as_uri() + "?mode=ro"
    values: dict[str, list[dict]] = defaultdict(list)
    pins, errors, empty_count = {}, [], 0
    with sqlite3.connect(uri, uri=True, timeout=10) as db:
        before = completed_tasks(db)
        for task_id, receipt_name, raw_name, expected_rows in before:
            try:
                receipt_path = safe_source(tej, receipt_name)
                receipt_sha = sha256_file(receipt_path)
                receipt = json.loads(receipt_path.read_bytes())
                if (receipt.get("task_id") != task_id or receipt.get("raw_path") != raw_name
                        or receipt.get("exported_rows") != expected_rows):
                    raise ValueError("database and receipt identity disagree")
                raw_path = safe_source(tej, receipt["raw_path"])
                parquet_path = safe_source(tej, receipt["parquet_path"])
                current = {receipt_path: receipt_sha, raw_path: sha256_file(raw_path),
                           parquet_path: sha256_file(parquet_path)}
                if (current[raw_path] != receipt.get("raw_sha256")
                        or current[parquet_path] != receipt.get("parquet_sha256")):
                    raise ValueError("native file digest disagrees with receipt")
                raw = json.loads(raw_path.read_bytes())
                rows = snapshot_rows(receipt, raw, pl.read_parquet(parquet_path))
                if any(sha256_file(path) != digest for path, digest in current.items()):
                    raise ValueError("native files changed during read")
                if receipt.get("source_outcome") == "explicit_empty_scope":
                    empty_count += 1
                pins.update({str(path.relative_to(workspace)): digest for path, digest in current.items()})
                for row in rows:
                    values[row["symbol"]].append(row)
            except (ValueError, OSError, KeyError, TypeError, json.JSONDecodeError, pl.exceptions.PolarsError) as exc:
                errors.append({"task_id": task_id, "error": str(exc)})
        after = completed_tasks(db)
    if before != after or sha256_file(candidates) != candidate_sha:
        raise ValueError("source task inventory or candidate input changed during audit")
    counts, manual_counts, positive = Counter(), Counter(), {"0845": Counter(), "0900": Counter()}
    samples, listing_rows = [], []
    for row in panel.iter_rows(named=True):
        symbol = row["product"] + row["contract"]
        result = compare_first_observation(row, values.get(symbol, []))
        listing_rows.append(listing_record(row,values))
        counts[result] += 1
        if row["state"] == "matches_2009_manual_schedule_candidate":
            manual_counts[result] += 1
        for clock in positive:
            if (row["source_status"] == "raw_receipt_matched"
                    and row[f"{clock}_raw_print_rows"] > 0 and row[f"{clock}_invalid_raw_rows"] == 0):
                positive[clock][result] += 1
        if result == "listed_after_first_observation_conflict" and len(samples) < 10:
            samples.append({"date": row["date"].isoformat(), "symbol": symbol,
                            "vendor_task_ids": sorted({v["task_id"] for v in values[symbol]})})
    result = {
        "contract": "tw_futures_tej_first_observation_snapshot_audit_v1",
        "observed_at_utc": datetime.now(UTC).isoformat(),
        "candidate_rows": panel.height, "vendor_tasks_complete": len(before),
        "vendor_tasks_verified": len(before) - len(errors), "vendor_tasks_rejected": errors,
        "vendor_verified_explicit_empty_tasks": empty_count,
        "vendor_verified_symbols": len(values), "comparison_counts": dict(sorted(counts.items())),
        "manual_schedule_candidate_counts": dict(sorted(manual_counts.items())),
        "positive_raw_window_counts": {key: dict(sorted(value.items())) for key, value in positive.items()},
        "later_listing_conflict_samples": samples,
        "input_sha256": {str(candidates.relative_to(workspace)): candidate_sha,
                         str(candidate_report.relative_to(workspace)): sha256_file(candidate_report),
                         str(Path(__file__).resolve().relative_to(workspace)): sha256_file(Path(__file__)),
                         **pins, **extra_pins},
        "scope": "Retrospective native vendor snapshots compared with first official observed trades. "
                 "Not a historical listing announcement, fill, position capacity, or model input.",
        "historical_point_in_time_verified": False, "financial_or_training_auto_adopted": False,
    }
    if listing_output is not None:
        if lifetime_panel is not None:
            from stockagent.data.tw_futures_portfolio_daily import _OFFICIAL_PRODUCT_OVERRIDES
            listing_rows=[listing_record(row,values,product_aliases=_OFFICIAL_PRODUCT_OVERRIDES)
                          for row in lifetime_panel.iter_rows(named=True)]
        listing_output = listing_output.absolute()
        if (listing_output.exists() or listing_output.is_symlink()
                or not listing_output.is_relative_to(workspace / 'data_tw_index_futures')):
            raise ValueError('new data_tw_index_futures listing evidence output required')
        frame = pl.DataFrame(listing_rows).with_columns(
            pl.col('vendor_listed_date').cast(pl.Date), pl.col('first_observed_date').cast(pl.Date))
        atomic_write_parquet(listing_output, frame)
        result['listing_evidence'] = {'contract': 'tej_retrospective_listing_first_observation_bound_v1',
            'path': str(listing_output.relative_to(workspace)), 'sha256': sha256_file(listing_output),
            'rows': frame.height, 'membership_widened': False, 'usable_as_historical_feature': False,
            'scope': 'all_canonical_physical_lifetimes' if lifetime_panel is not None else 'omitted_monthly_candidates',
            'state_counts':dict(Counter(frame['listing_evidence_state']))}
    if any(sha256_file(workspace/path)!=digest for path,digest in extra_pins.items()):
        raise ValueError('physical lifetime source changed during listing audit')
    atomic_write_json(report, result)
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--workspace", type=Path, default=Path.cwd())
    p.add_argument("--candidates", type=Path, required=True)
    p.add_argument("--candidate-report", type=Path, required=True)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument('--listing-output', type=Path,
                   help='Materialize source-bound dates without widening observed lifetimes or declaring PIT admission')
    p.add_argument('--physical-lifetimes', type=Path,
                   help='Compare every canonical legal life, including native aliases and weekly full symbols')
    args = p.parse_args()
    result = audit(args.workspace, args.candidates, args.candidate_report, args.report,
                   listing_output=args.listing_output,physical_lifetimes=args.physical_lifetimes)
    print(json.dumps({key: result[key] for key in ("candidate_rows", "vendor_tasks_complete",
        "vendor_tasks_verified", "vendor_tasks_rejected", "comparison_counts",
        "manual_schedule_candidate_counts", "positive_raw_window_counts")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
