"""Causal adapters for non-exchange public crypto context.

Every adapter emits rows at the UTC-midnight decision boundary.  A source row
is usable only when its explicit ``available_at_utc`` is no later than that
boundary.  Latest-view archives without a historical publication clock are
therefore useful only from their first locally observed vintage onward.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import date, datetime, time, timedelta, timezone
import hashlib
from pathlib import Path
from typing import Callable

import numpy as np
import polars as pl
from stockagent.data.polars_io import read_parquet as read_source_parquet, scan_parquet as scan_source_parquet
from stockagent.data.decision_index import DecisionIndex
from stockagent.data.working_parquet import source_is_file
from stockagent.data.partitioned_parquet import discover_sources


MARKET_SYMBOL = "__MARKET__"

FRED_MACRO_SPECS: dict[str, tuple[str, Callable[[float], float]]] = {
    "DFF": ("crypto_public_macro_fed_funds_rate", lambda value: value / 100.0),
    "SOFR": ("crypto_public_macro_sofr", lambda value: value / 100.0),
    "DGS2": ("crypto_public_macro_treasury_2y", lambda value: value / 100.0),
    "DGS10": ("crypto_public_macro_treasury_10y", lambda value: value / 100.0),
    "T10Y2Y": (
        "crypto_public_macro_treasury_10y_2y_spread",
        lambda value: value / 100.0,
    ),
    "DTWEXBGS": ("crypto_public_macro_dollar_index_log", lambda value: np.log(value)),
    "VIXCLS": ("crypto_public_macro_vix_log1p", lambda value: np.log1p(value)),
    "BAMLH0A0HYM2": (
        "crypto_public_macro_high_yield_spread",
        lambda value: value / 100.0,
    ),
    "WALCL": (
        "crypto_public_macro_fed_balance_sheet_log1p",
        lambda value: np.log1p(value),
    ),
    "RRPONTSYD": (
        "crypto_public_macro_reverse_repo_log1p",
        lambda value: np.log1p(value),
    ),
    "NFCI": ("crypto_public_macro_financial_conditions", float),
}
FRED_FEATURES = tuple(spec[0] for spec in FRED_MACRO_SPECS.values()) + (
    "crypto_public_macro_available_fraction",
    "crypto_public_macro_max_age_days",
)

SEC_MARKET_FEATURES = (
    "crypto_public_sec_etf_filings_1d_log1p",
    "crypto_public_sec_etf_filings_7d_log1p",
    "crypto_public_sec_etf_filings_30d_log1p",
    "crypto_public_sec_etf_registration_30d_log1p",
    "crypto_public_sec_etf_periodic_30d_log1p",
    "crypto_public_sec_etf_available",
)
SEC_ASSET_FEATURES = (
    "crypto_public_sec_asset_filings_7d_log1p",
    "crypto_public_sec_asset_filings_30d_log1p",
    "crypto_public_sec_asset_registration_30d_log1p",
    "crypto_public_sec_asset_periodic_30d_log1p",
    "crypto_public_sec_asset_available",
)

COINMETRICS_METRICS: dict[str, tuple[str, Callable[[float], float]]] = {
    "AdrActCnt": ("crypto_public_onchain_active_addresses_log1p", np.log1p),
    "AdrBalCnt": ("crypto_public_onchain_balance_addresses_log1p", np.log1p),
    "TxCnt": ("crypto_public_onchain_tx_count_log1p", np.log1p),
    "TxTfrCnt": ("crypto_public_onchain_transfer_count_log1p", np.log1p),
    "FeeTotNtv": ("crypto_public_onchain_fees_native_log1p", np.log1p),
    "IssTotNtv": ("crypto_public_onchain_issuance_native_log1p", np.log1p),
    "SplyCur": ("crypto_public_onchain_supply_log1p", np.log1p),
    "CapMVRVCur": ("crypto_public_onchain_mvrv_log", np.log),
    "HashRate": ("crypto_public_onchain_hashrate_log1p", np.log1p),
}
COINMETRICS_FEATURES = tuple(spec[0] for spec in COINMETRICS_METRICS.values()) + (
    "crypto_public_onchain_exchange_netflow_usd_signed_log1p",
    "crypto_public_onchain_age_days",
    "crypto_public_onchain_available_fraction",
)

COINGECKO_MARKET_FEATURES = (
    "crypto_public_coingecko_total_market_cap_log1p",
    "crypto_public_coingecko_total_volume_log1p",
    "crypto_public_coingecko_btc_dominance",
    "crypto_public_coingecko_eth_dominance",
    "crypto_public_coingecko_market_cap_change_24h",
    "crypto_public_coingecko_active_assets_log1p",
    "crypto_public_coingecko_markets_log1p",
    "crypto_public_coingecko_market_available",
)
COINGECKO_ASSET_FEATURES = (
    "crypto_public_coingecko_market_cap_log1p",
    "crypto_public_coingecko_fdv_to_market_cap_log",
    "crypto_public_coingecko_volume_to_market_cap_log",
    "crypto_public_coingecko_market_cap_rank_log1p",
    "crypto_public_coingecko_circulating_supply_log1p",
    "crypto_public_coingecko_symbol_match_share",
    "crypto_public_coingecko_asset_available",
)

ETF_ISSUER_FEATURES = (
    "crypto_public_etf_holdings_value_usd_log1p",
    "crypto_public_etf_holdings_units_log1p",
    "crypto_public_etf_reserve_coverage_log",
    "crypto_public_etf_issuer_available",
)

# Exact Community asset identifiers are deliberately limited to well-known
# native assets.  Coin Metrics asset ids are not a universal ticker namespace,
# so guessing every Bybit base would create silent cross-asset contamination.
COINMETRICS_SAFE_ASSET_IDS = frozenset(
    {
        "ada",
        "algo",
        "apt",
        "atom",
        "avax",
        "bch",
        "bnb",
        "btc",
        "doge",
        "dot",
        "etc",
        "eth",
        "fil",
        "hbar",
        "icp",
        "link",
        "ltc",
        "near",
        "sol",
        "sui",
        "trx",
        "xlm",
        "xrp",
    }
)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def _parse_utc(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip().replace("Z", "+00:00")
        if not text:
            return None
        parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _decision_cutoff(value: str) -> datetime:
    return datetime.combine(date.fromisoformat(value), time.min, tzinfo=timezone.utc)


def _decision_prefix(dates: list[str]) -> list[datetime]:
    """Plan the valid prefix and let the caller raise at the invalid decision.

    Some adapters validate source files and the first decisions before
    parsing later dates. Preserve that order even when a date is malformed.
    """
    cutoffs = []
    for value in dates:
        try:
            cutoffs.append(_decision_cutoff(value))
        except (TypeError, ValueError):
            break
    return cutoffs


def _base_candidate(base: str) -> str:
    normalized = str(base).strip().upper()
    for multiplier in ("1000000", "10000", "1000"):
        stripped = normalized.removeprefix(multiplier)
        if stripped != normalized:
            return stripped
    return normalized


def _empty_market_rows(
    dates: list[str], features: tuple[str, ...]
) -> list[dict[str, object]]:
    return [
        {"date": value, "symbol": MARKET_SYMBOL, **{name: None for name in features}}
        for value in dates
    ]


def fred_macro_rows(
    path: Path, dates: list[str]
) -> tuple[pl.DataFrame, dict[str, object]]:
    rows = _empty_market_rows(dates, FRED_FEATURES)
    if not source_is_file(path):
        return pl.from_dicts(rows), {"status": "missing", "path": str(path)}
    raw = read_source_parquet(path)
    required = {"series_id", "observation_date", "value", "available_at_utc"}
    if missing := required - set(raw.columns):
        raise ValueError(f"FRED macro observations missing columns: {sorted(missing)}")
    records: list[dict[str, object]] = []
    for record in raw.select(required).drop_nulls("value").to_dicts():
        available = _parse_utc(record["available_at_utc"])
        if available is None:
            continue
        records.append(
            {
                **record,
                "available": available,
                "observation": date.fromisoformat(str(record["observation_date"])),
            }
        )
    selected_counts = [0] * len(rows)
    ages_by_row: list[list[int]] = [[] for _ in rows]
    for series_id, (feature, transform) in FRED_MACRO_SPECS.items():
        series_records = sorted(
            (item for item in records if item["series_id"] == series_id),
            key=lambda item: item["available"],
        )
        pointer = 0
        selected: dict[str, object] | None = None
        for index, output in enumerate(rows):
            cutoff = _decision_cutoff(str(output["date"]))
            while (
                pointer < len(series_records)
                and series_records[pointer]["available"] <= cutoff
            ):
                candidate = series_records[pointer]
                if candidate["observation"] < cutoff.date() and (
                    selected is None
                    or (candidate["observation"], candidate["available"])
                    > (selected["observation"], selected["available"])
                ):
                    selected = candidate
                pointer += 1
            if selected is None or selected["observation"] >= cutoff.date():
                continue
            transformed = float(transform(float(selected["value"])))
            if not np.isfinite(transformed):
                continue
            output[feature] = transformed
            selected_counts[index] += 1
            ages_by_row[index].append((cutoff.date() - selected["observation"]).days)
    for index, output in enumerate(rows):
        output["crypto_public_macro_available_fraction"] = selected_counts[index] / len(
            FRED_MACRO_SPECS
        )
        output["crypto_public_macro_max_age_days"] = (
            float(max(ages_by_row[index])) if ages_by_row[index] else None
        )
    earliest = min((item["available"] for item in records), default=None)
    return pl.from_dicts(rows, infer_schema_length=None), {
        "status": "included_initial_release_vintages",
        "path": str(path),
        "sha256": _sha256(path),
        "rows": len(records),
        "series": sorted({str(item["series_id"]) for item in records}),
        "earliest_available_at_utc": earliest.isoformat() if earliest else None,
        "availability_contract": "initial_release_realtime_start_plus_one_utc_day",
        "revision_backprojection": False,
    }


def _is_registration_form(form: str) -> bool:
    value = form.upper()
    return value.startswith(
        ("S-1", "S-3", "N-1A", "N-2", "485", "497", "424", "POS", "FWP")
    )


def _is_periodic_form(form: str) -> bool:
    return form.upper().startswith(("8-K", "10-K", "10-Q"))


class _FilingDates:
    """Sorted UTC decision dates for one batch. Keep one entry per filing."""

    def __init__(self, records: list[dict[str, object]]) -> None:
        self.filings = sorted(item["decision_date"] for item in records)
        self.registration = sorted(
            item["decision_date"] for item in records if item["registration"]
        )
        self.periodic = sorted(
            item["decision_date"] for item in records if item["periodic"]
        )


def _window_count(sorted_dates: list[date], cutoff_date: date, days: int) -> int:
    """Count both boundaries, including multiple filings on the same date."""
    if days < 1:
        return 0
    start = cutoff_date - timedelta(days=days - 1)
    return bisect_right(sorted_dates, cutoff_date) - bisect_left(sorted_dates, start)


def sec_etf_filing_rows(
    sec_root: Path,
    dates: list[str],
    symbol_bases: dict[str, str],
) -> tuple[pl.DataFrame, dict[str, object]]:
    paths = sorted(discover_sources(sec_root, '*/filings.parquet'))
    market_rows = _empty_market_rows(dates, SEC_MARKET_FEATURES)
    if not paths:
        return pl.from_dicts(market_rows), {
            "status": "missing",
            "path": str(sec_root),
        }
    raw = pl.concat(
        [
            read_source_parquet(
                path,
                columns=[
                    "accession_number",
                    "registered_assets",
                    "form",
                    "available_at_utc",
                ],
            )
            for path in paths
        ],
        how="diagonal_relaxed",
    ).unique("accession_number")
    records: list[dict[str, object]] = []
    for item in raw.to_dicts():
        available = _parse_utc(item["available_at_utc"])
        if available is None:
            continue
        first_decision = available.date()
        if available.timetz().replace(tzinfo=None) != time.min:
            first_decision += timedelta(days=1)
        form = str(item["form"] or "")
        records.append(
            {
                "decision_date": first_decision,
                "asset": str(item["registered_assets"] or "").upper(),
                "registration": _is_registration_form(form),
                "periodic": _is_periodic_form(form),
            }
        )
    market_dates = _FilingDates(records)
    first_decision = market_dates.filings[0] if market_dates.filings else None
    by_asset_symbols: dict[str, list[str]] = {}
    for symbol, raw_base in symbol_bases.items():
        base = _base_candidate(raw_base)
        if any(item["asset"] == base for item in records):
            by_asset_symbols.setdefault(base, []).append(symbol)
    dates_by_asset = {
        asset: _FilingDates([item for item in records if item["asset"] == asset])
        for asset in by_asset_symbols
    }
    output_rows: list[dict[str, object]] = []
    for output in market_rows:
        target = date.fromisoformat(str(output["date"]))
        output.update(
            {
                "crypto_public_sec_etf_filings_1d_log1p": float(
                    np.log1p(_window_count(market_dates.filings, target, 1))
                ),
                "crypto_public_sec_etf_filings_7d_log1p": float(
                    np.log1p(_window_count(market_dates.filings, target, 7))
                ),
                "crypto_public_sec_etf_filings_30d_log1p": float(
                    np.log1p(_window_count(market_dates.filings, target, 30))
                ),
                "crypto_public_sec_etf_registration_30d_log1p": float(
                    np.log1p(_window_count(market_dates.registration, target, 30))
                ),
                "crypto_public_sec_etf_periodic_30d_log1p": float(
                    np.log1p(_window_count(market_dates.periodic, target, 30))
                ),
                "crypto_public_sec_etf_available": float(
                    first_decision is not None and target >= first_decision
                ),
            }
        )
        output_rows.append(output)
        for base, symbols in by_asset_symbols.items():
            matching = dates_by_asset[base]
            asset_first = matching.filings[0]
            values = {
                "date": output["date"],
                "crypto_public_sec_asset_filings_7d_log1p": float(
                    np.log1p(_window_count(matching.filings, target, 7))
                ),
                "crypto_public_sec_asset_filings_30d_log1p": float(
                    np.log1p(_window_count(matching.filings, target, 30))
                ),
                "crypto_public_sec_asset_registration_30d_log1p": float(
                    np.log1p(_window_count(matching.registration, target, 30))
                ),
                "crypto_public_sec_asset_periodic_30d_log1p": float(
                    np.log1p(_window_count(matching.periodic, target, 30))
                ),
                "crypto_public_sec_asset_available": float(target >= asset_first),
            }
            output_rows.extend({**values, "symbol": symbol} for symbol in symbols)
    return pl.from_dicts(output_rows, infer_schema_length=None), {
        "status": "included_acceptance_time_aligned",
        "path": str(sec_root),
        "files": len(paths),
        "filings": len(records),
        "first_decision_date": first_decision.isoformat() if first_decision else None,
        "availability_contract": "sec_acceptance_datetime_le_decision_cutoff",
        "entity_universe_risk": "current_crypto_etf_registry_survivorship_selection",
    }


def _safe_transform(
    transform: Callable[[float], float], value: float | None
) -> float | None:
    if value is None or not np.isfinite(value):
        return None
    if transform in {np.log, np.log1p} and value <= (
        0.0 if transform is np.log else -1.0
    ):
        return None
    transformed = float(transform(float(value)))
    return transformed if np.isfinite(transformed) else None


def coinmetrics_vintage_rows(
    vintage_root: Path,
    dates: list[str],
    symbol_bases: dict[str, str],
) -> tuple[pl.DataFrame, dict[str, object]]:
    by_asset: dict[str, list[str]] = {}
    for symbol, raw_base in symbol_bases.items():
        asset = _base_candidate(raw_base).lower()
        if (
            asset in COINMETRICS_SAFE_ASSET_IDS
            and source_is_file(vintage_root / f"{asset}_vintages.parquet")
        ):
            by_asset.setdefault(asset, []).append(symbol)
    output: list[dict[str, object]] = []
    input_rows = 0
    first_available: datetime | None = None
    target_metrics = set(COINMETRICS_METRICS) | {"FlowInExUSD", "FlowOutExUSD"}
    cutoffs = [_decision_cutoff(value) for value in dates]
    max_cutoff = max(cutoffs, default=None)
    if max_cutoff is None:
        return pl.DataFrame(), {"status": "empty_dates", "path": str(vintage_root)}
    for asset, symbols in by_asset.items():
        path = vintage_root / f"{asset}_vintages.parquet"
        raw = (
            scan_source_parquet(path)
            .filter(
                pl.col("metric").is_in(target_metrics) & pl.col("value").is_not_null()
            )
            .select("date", "metric", "value", "available_at_utc")
            .collect()
        )
        index = DecisionIndex(cutoffs)
        for item in raw.iter_rows(named=True):
            available = _parse_utc(item["available_at_utc"])
            if available is None or available > max_cutoff:
                continue
            event_date = date.fromisoformat(str(item["date"]))
            input_rows += 1
            first_available = (
                available
                if first_available is None
                else min(first_available, available)
            )
            index.offer(
                str(item["metric"]), available, (event_date, available),
                {"value": item["value"], "event_date": event_date}, event_day=event_date,
            )
        latest_at = index.snapshots()
        for decision_text, cutoff in zip(dates, cutoffs, strict=True):
            latest = latest_at[cutoff]
            if not latest:
                continue
            feature_values: dict[str, float | None] = {}
            ages: list[int] = []
            observed = 0
            for metric, (feature, transform) in COINMETRICS_METRICS.items():
                item = latest.get(metric)
                transformed = _safe_transform(
                    transform, float(item["value"]) if item is not None else None
                )
                feature_values[feature] = transformed
                if transformed is not None and item is not None:
                    observed += 1
                    ages.append((cutoff.date() - item["event_date"]).days)
            inflow = latest.get("FlowInExUSD")
            outflow = latest.get("FlowOutExUSD")
            netflow: float | None = None
            if inflow is not None and outflow is not None:
                raw_netflow = float(inflow["value"]) - float(outflow["value"])
                netflow = float(np.sign(raw_netflow) * np.log1p(abs(raw_netflow)))
                observed += 1
                ages.extend(
                    [
                        (cutoff.date() - inflow["event_date"]).days,
                        (cutoff.date() - outflow["event_date"]).days,
                    ]
                )
            feature_values[
                "crypto_public_onchain_exchange_netflow_usd_signed_log1p"
            ] = netflow
            feature_values["crypto_public_onchain_age_days"] = (
                float(max(ages)) if ages else None
            )
            feature_values["crypto_public_onchain_available_fraction"] = observed / (
                len(COINMETRICS_METRICS) + 1
            )
            for symbol in symbols:
                output.append(
                    {"date": decision_text, "symbol": symbol, **feature_values}
                )
    status = (
        "included_prospective_vintages"
        if output
        else (
            "unavailable_before_first_vintage" if by_asset else "no_safe_asset_mapping"
        )
    )
    return (
        pl.from_dicts(output, infer_schema_length=None) if output else pl.DataFrame(),
        {
            "status": status,
            "path": str(vintage_root),
            "mapped_assets": sorted(by_asset),
            "mapped_symbols": sum(len(value) for value in by_asset.values()),
            "input_rows_before_cutoff": input_rows,
            "earliest_available_at_utc": first_available.isoformat()
            if first_available
            else None,
            "availability_contract": "retrieval_vintage_available_at_le_decision_cutoff",
            "latest_view_history_backprojected": False,
        },
    )


def _snapshot_files(root: Path, dataset: str) -> list[Path]:
    return sorted(discover_sources(root / "snapshots" / dataset, '**/*.parquet'))


def _coingecko_assets(
    frame: pl.DataFrame, bases: dict[str, str]
) -> list[dict[str, object]]:
    """Index a chosen snapshot once. Maintain original symbol and reduction order."""
    if not bases:
        return []
    wanted = list(dict.fromkeys(bases.values()))
    normalized = pl.col("symbol").str.to_lowercase()
    # Reduce the native columns together before converting any row to Python.
    # A single-symbol query need not build a hash set or scan rejected rows here.
    if len(wanted) == 1:
        candidates = frame.filter(normalized == wanted[0])
    elif frame.schema.get("symbol") == pl.String:
        candidates = frame.filter(normalized.is_in(wanted))
    else:
        # Keep the original typed expression (including its schema error) on
        # non-string inputs. Do not coerce numeric identifiers to text.
        candidates = pl.concat([frame.filter(normalized == base) for base in wanted])
    if not candidates.height:
        return []
    valid = candidates.filter(
        pl.col("market_cap").is_finite() & (pl.col("market_cap") > 0)
    )
    indices: dict[str, list[int]] = {}
    for pos, base in enumerate(valid["symbol"].str.to_lowercase()):
        indices.setdefault(base, []).append(pos)
    by_base = {}
    for base in wanted:
        positions = indices.get(base)
        if not positions:
            continue
        if len(positions) == 1:
            selected = valid.row(positions[0], named=True)
            share = 1.0
        else:
            # Keep the original Polars reduction and order for collisions.
            matches = valid[positions].sort("market_cap", descending=True)
            total_cap = float(matches["market_cap"].sum())
            selected = matches.row(0, named=True)
            share = float(selected["market_cap"]) / total_cap if total_cap > 0 else 0.0
        if share < 0.90:
            continue
        cap = float(selected["market_cap"])
        fdv = selected.get("fully_diluted_valuation")
        volume = selected.get("total_volume")
        by_base[base] = {
            "crypto_public_coingecko_market_cap_log1p": float(np.log1p(cap)),
            "crypto_public_coingecko_fdv_to_market_cap_log": float(
                np.log(float(fdv) / cap)
            )
            if fdv is not None and float(fdv) > 0
            else None,
            "crypto_public_coingecko_volume_to_market_cap_log": float(
                np.log(float(volume) / cap)
            )
            if volume is not None and float(volume) > 0
            else None,
            "crypto_public_coingecko_market_cap_rank_log1p": _safe_transform(
                np.log1p, selected.get("market_cap_rank")
            ),
            "crypto_public_coingecko_circulating_supply_log1p": _safe_transform(
                np.log1p, selected.get("circulating_supply")
            ),
            "crypto_public_coingecko_symbol_match_share": share,
            "crypto_public_coingecko_asset_available": 1.0,
        }
    return [
        {"symbol": symbol, **by_base[base]}
        for symbol, base in bases.items()
        if base in by_base
    ]


def coingecko_snapshot_rows(
    root: Path,
    dates: list[str],
    symbol_bases: dict[str, str],
) -> tuple[pl.DataFrame, dict[str, object]]:
    global_paths = _snapshot_files(root, "coingecko_global_snapshot")
    market_paths = _snapshot_files(root, "coingecko_market_snapshot")
    market_rows = _empty_market_rows(dates, COINGECKO_MARKET_FEATURES)
    if not global_paths and not market_paths:
        return pl.from_dicts(market_rows), {"status": "missing", "path": str(root)}
    cutoffs = _decision_prefix([str(row["date"]) for row in market_rows])
    globals_by_time = DecisionIndex(cutoffs)
    markets_by_time = DecisionIndex(cutoffs)
    earliest = None
    for path in global_paths:
        for item in read_source_parquet(path).iter_rows(named=True):
            available = _parse_utc(item.get("available_at_utc"))
            if available is not None:
                earliest = available if earliest is None else min(earliest, available)
                globals_by_time.offer("global", available, available, item)
    for path in market_paths:
        frame = read_source_parquet(path)
        available = _parse_utc(frame["available_at_utc"][0]) if frame.height else None
        if available is not None:
            earliest = available if earliest is None else min(earliest, available)
            markets_by_time.offer("market", available, available, (available, frame))
    global_at = globals_by_time.snapshots()
    market_at = markets_by_time.snapshots()
    bases = {symbol: _base_candidate(base).lower() for symbol, base in symbol_bases.items()}
    assets_at = {}
    output: list[dict[str, object]] = []
    match_shares: list[float] = []
    for index, row in enumerate(market_rows):
        cutoff = cutoffs[index] if index < len(cutoffs) else _decision_cutoff(str(row["date"]))
        selected = global_at[cutoff].get("global")
        if selected is not None:
            row.update(
                {
                    "crypto_public_coingecko_total_market_cap_log1p": _safe_transform(
                        np.log1p, selected.get("total_market_cap_usd")
                    ),
                    "crypto_public_coingecko_total_volume_log1p": _safe_transform(
                        np.log1p, selected.get("total_volume_usd")
                    ),
                    "crypto_public_coingecko_btc_dominance": float(
                        selected["btc_dominance_pct"]
                    )
                    / 100.0,
                    "crypto_public_coingecko_eth_dominance": float(
                        selected["eth_dominance_pct"]
                    )
                    / 100.0,
                    "crypto_public_coingecko_market_cap_change_24h": float(
                        selected["market_cap_change_percentage_24h_usd"]
                    )
                    / 100.0,
                    "crypto_public_coingecko_active_assets_log1p": _safe_transform(
                        np.log1p, selected.get("active_cryptocurrencies")
                    ),
                    "crypto_public_coingecko_markets_log1p": _safe_transform(
                        np.log1p, selected.get("markets")
                    ),
                    "crypto_public_coingecko_market_available": 1.0,
                }
            )
        output.append(row)
        current = market_at[cutoff].get("market")
        if current is None:
            continue
        available, frame = current
        if available not in assets_at:
            assets = _coingecko_assets(frame, bases)
            assets_at[available] = assets
            match_shares.extend(item["crypto_public_coingecko_symbol_match_share"] for item in assets)
        output.extend({"date": row["date"], **item} for item in assets_at[available])
    return pl.from_dicts(output, infer_schema_length=None), {
        "status": "included_prospective_snapshots",
        "path": str(root),
        "global_snapshots": len(global_paths),
        "market_snapshots": len(market_paths),
        "earliest_available_at_utc": earliest.isoformat() if earliest else None,
        "asset_mapping": "largest_market_cap_symbol_match_only_if_share_ge_0.90",
        "minimum_accepted_symbol_match_share": min(match_shares)
        if match_shares
        else None,
        "historical_snapshot_backprojection": False,
    }


def _issuer_by_asset(frame: pl.DataFrame):
    by_asset = {}
    for item in frame.iter_rows(named=True):
        available = _parse_utc(item["available_at_utc"])
        if available is not None:
            base = str(item.get("asset") or "").upper()
            by_asset.setdefault(base, []).append((available, item))
    return by_asset


def _issuer_holdings(rows, base, cutoffs, last):
    """A release replaces its issuer's entire set, even if no ticker matches."""
    releases = {}
    first = None
    for position, (available, item) in enumerate(rows):
        if last is None or available > last:
            continue
        first = available if first is None else min(first, available)
        key = (str(item["source_id"]), available)
        group = releases.setdefault(key, [])
        if str(item.get("holding_ticker") or "").upper() == base:
            group.append((position, item))

    changes = DecisionIndex(cutoffs)
    for (issuer, available), group in releases.items():
        changes.offer(issuer, available, available, group)

    totals = {}
    prior = None
    for cutoff, view in changes.snapshots().items():
        if not view:
            continue
        if view is not prior:
            # Preserve the original file's floating-point summation order
            # across issuers. Do not sum by issuer and re-associate.
            chosen = sorted(pair for group in view.values() for pair in group)
            market_value = sum(float(item.get("market_value_usd") or 0.0) for _, item in chosen)
            units = sum(float(item.get("quantity") or 0.0) for _, item in chosen)
            prior = view
        totals[cutoff] = market_value, units
    return first, totals


def etf_issuer_snapshot_rows(
    root: Path,
    dates: list[str],
    symbol_bases: dict[str, str],
) -> tuple[pl.DataFrame, dict[str, object]]:
    holdings_path = root / "normalized" / "issuer_holdings_snapshots.parquet"
    reserves_path = root / "normalized" / "issuer_reserve_snapshots.parquet"
    if not source_is_file(holdings_path) and not source_is_file(reserves_path):
        return pl.DataFrame(), {"status": "missing", "path": str(root)}
    holdings = (
        read_source_parquet(holdings_path) if source_is_file(holdings_path) else pl.DataFrame()
    )
    reserves = (
        read_source_parquet(reserves_path) if source_is_file(reserves_path) else pl.DataFrame()
    )
    holding_records = _issuer_by_asset(holdings)
    reserve_records = _issuer_by_asset(reserves)
    source_assets = holding_records.keys() | reserve_records.keys()
    by_asset_symbols: dict[str, list[str]] = {}
    for symbol, raw_base in symbol_bases.items():
        base = _base_candidate(raw_base)
        if base in source_assets:
            by_asset_symbols.setdefault(base, []).append(symbol)
    cutoffs = _decision_prefix(dates)
    last = max(cutoffs, default=None)
    totals = {}
    reserve_changes = DecisionIndex(cutoffs)
    first_available = None
    for base in by_asset_symbols:
        first, totals[base] = _issuer_holdings(
            holding_records.get(base, ()), base, cutoffs, last
        )
        if first is not None:
            first_available = first if first_available is None else min(first_available, first)
        for available, item in reserve_records.get(base, ()):
            reserve_changes.offer(base, available, available, (available, item))
    reserves_at = reserve_changes.snapshots()
    output: list[dict[str, object]] = []
    for pos, decision_text in enumerate(dates):
        cutoff = cutoffs[pos] if pos < len(cutoffs) else _decision_cutoff(decision_text)
        for base, symbols in by_asset_symbols.items():
            values: dict[str, object] = {"date": decision_text}
            any_value = False
            if cutoff in totals[base]:
                market_value, units = totals[base][cutoff]
                values["crypto_public_etf_holdings_value_usd_log1p"] = (
                    float(np.log1p(market_value)) if market_value > 0 else None
                )
                values["crypto_public_etf_holdings_units_log1p"] = (
                    float(np.log1p(units)) if units > 0 else None
                )
                any_value = market_value > 0 or units > 0
            if base in reserves_at[cutoff]:
                available, selected = reserves_at[cutoff][base]
                nav = float(selected.get("nav_asset_units") or 0.0)
                reserve = float(selected.get("reserve_asset_units") or 0.0)
                values["crypto_public_etf_reserve_coverage_log"] = (
                    float(np.log(reserve / nav)) if nav > 0 and reserve > 0 else None
                )
                any_value = True
                first_available = (
                    available
                    if first_available is None
                    else min(first_available, available)
                )
            if any_value:
                values["crypto_public_etf_issuer_available"] = 1.0
                output.extend({**values, "symbol": symbol} for symbol in symbols)
    return (
        pl.from_dicts(output, infer_schema_length=None) if output else pl.DataFrame(),
        {
            "status": "included_prospective_issuer_snapshots"
            if output
            else "unavailable_before_first_snapshot",
            "path": str(root),
            "holdings_rows": holdings.height,
            "reserve_rows": reserves.height,
            "earliest_available_at_utc": first_available.isoformat()
            if first_available
            else None,
            "availability_contract": "issuer_available_at_le_decision_cutoff",
            "issuer_assertion_not_independent_audit": True,
            "historical_snapshot_backprojection": False,
        },
    )
