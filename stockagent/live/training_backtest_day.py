"""Dated portfolio facts for the training dashboard's fold comparison."""

from __future__ import annotations

from bisect import bisect_left
import csv
from datetime import date
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import re

from stockagent.live.training_monitor import _read_file, _read_json


CONTRACT = "stockagent_training_backtest_day_v1"
PROJECTION_VERSION = 2
MAX_DAY_FILE_BYTES = 32 * 1024**2
_CONTRACT_LABEL = re.compile(r"([A-Z0-9]{2,5}) 20\d{2}(?:0[1-9]|1[0-2])(?:[WF][1-5])?")
_UNDERLYING_SYMBOL = re.compile(r"[0-9]{4,6}[A-Z]?")


def _number(value):
    value = float(value)
    return value if math.isfinite(value) else None


def _simple(log_return):
    if log_return > 700:
        return None
    return _number(math.expm1(log_return))


def valid_day(value):
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return False
    try:
        date.fromisoformat(value)
    except ValueError:
        return False
    return True


def day_file(root, run, fold, month):
    return root / "days" / f"{run}-{fold:03d}-{month}.json"


def write_day_projection(root, run, fold, revision, days):
    from downloader.artifact_io import atomic_write_json

    months = {}
    for day, value in days.items():
        months.setdefault(day[:7], {})[day] = value
    for month, rows in months.items():
        path = day_file(root, run, fold, month)
        atomic_write_json(path, {"revision": revision, "days": rows}, compact=True, durable=False)
    return list(months)


def simple_returns_from_curves(view, day):
    """Read the exact day boundaries of an unsampled fold NAV sequence."""
    if not view.get("nav") or not view.get("log_nav"):
        return None
    dates, strategy, benchmark = view["nav"]
    left = bisect_left(dates, day)
    right = bisect_left(dates, day + "\uffff", lo=left)
    if left == right:
        return None
    selected = next(row for row in view["folds"] if row["fold"] == view["selected_fold"])
    full_rows = (selected.get("scopes") or {}).get("full", {}).get("rows")
    if full_rows != len(dates):
        return {"strategy": {}, "benchmark": {}}
    return _return_snapshot(strategy, benchmark, view["log_nav"], left, right)


def _return_snapshot(strategy, benchmark, log_nav, left, right):
    records = {}
    for kind, nav, log in (("strategy", strategy, log_nav[1]), ("benchmark", benchmark, log_nav[2])):
        old = nav[left - 1] if left else 1.0
        end = nav[right - 1]
        previous_log = log[left - 1] if left else 0.0
        records[kind] = {"simple_return": _simple((log[right - 1] - previous_log) * math.log(10))
                         if old > 0.0 else None, "nav": end, "nav_change": end - old}
    return records


def project_full_curve_days(nav, log_nav):
    """Save exact daily boundaries before an intraday curve is reduced for display."""
    dates, strategy, benchmark = nav
    left = 0
    days = {}
    while left < len(dates):
        day = dates[left][:10]
        right = bisect_left(dates, day + "\uffff", lo=left)
        days[day] = _return_snapshot(strategy, benchmark, log_nav, left, right)
        left = right
    return days


def _file_key(path):
    try:
        info = path.stat()
    except OSError:
        return None
    return info.st_ino, info.st_size, info.st_mtime_ns


@lru_cache(maxsize=12)
def _cached_days(path, revision, generation):
    data = _read_json(path, limit=MAX_DAY_FILE_BYTES)
    return data.get("days", {}) if data.get("revision") == revision and _file_key(path) == generation else {}


def read_day_projection(root, run, fold, revision, day):
    path = day_file(root, run, fold, day[:7])
    generation = _file_key(path)
    return _cached_days(path, revision, generation).get(day, {}) if generation else {}


@lru_cache(maxsize=4)
def _verified_daily_source(path, expected, generation):
    with path.open("rb") as handle:
        sha = hashlib.file_digest(handle, "sha256").hexdigest()
    return path if sha == expected and _file_key(path) == generation else None


@lru_cache(maxsize=4)
def _pinned_daily_digest(clock, expected, generation):
    raw = _read_file(clock, limit=MAX_DAY_FILE_BYTES)
    if hashlib.sha256(raw).hexdigest() == expected and _file_key(clock) == generation:
        return json.loads(raw)["source_daily_sha256"]
    return None


def futures_symbol_source(repo, manifest):
    """Bind the dated slot names to the training release's execution-clock pin."""
    root = (repo / "data_tw_index_futures").resolve()
    try:
        details = manifest["mode_details"]
        daily = Path(manifest["configuration"]["trading"]["tw_futures_portfolio_data_path"]).resolve(strict=True)
        clock = Path(details["entry_clock_source"]).with_name("manifest.json").resolve(strict=True)
        if not daily.is_relative_to(root) or not clock.is_relative_to(root):
            return None
        digest = _pinned_daily_digest(clock, details["entry_clock_manifest_sha256"], _file_key(clock))
        return _verified_daily_source(daily, digest, _file_key(daily)) if digest else None
    except (OSError, KeyError, TypeError, ValueError):
        return None


@lru_cache(maxsize=4)
def _contract_names(path, source_key, receipt_key):
    receipt_path = path.with_suffix(".manifest.json")
    receipt = _read_json(receipt_path)
    raw = _read_file(path, limit=2 * 1024**2)
    if (receipt.get("dataset") != "taifex_contract_codes"
            or receipt.get("source_url") != "https://www.taifex.com.tw/cht/4/contractName"
            or receipt.get("sha256") != hashlib.sha256(raw).hexdigest()
            or _file_key(path) != source_key or _file_key(receipt_path) != receipt_key):
        return {}
    try:
        rows = list(csv.DictReader(raw.decode("utf-8").splitlines()))
    except (csv.Error, UnicodeError):
        return {}
    if len(rows) != receipt.get("rows"):
        return {}
    return {row["code"]: row["product_name"] for row in rows
            if row.get("code") and row.get("product_name")}


@lru_cache(maxsize=4)
def _stock_names(path, generation):
    raw = _read_file(path, limit=2 * 1024**2)
    if _file_key(path) != generation:
        return {}
    try:
        rows = list(csv.DictReader(raw.decode("utf-8").splitlines()))
    except (csv.Error, UnicodeError):
        return {}
    names = {}
    for row in rows:
        if row.get("source") == "twse_tpex_official" and row.get("code") and row.get("name"):
            code, name = row["code"], row["name"]
            names[code] = name if names.get(code, name) == name else None
    return names


def _named_positions(repo, side):
    """Resolve display names without assigning a ticker to an unidentified contract."""
    kind = side.get("position_kind")
    if kind not in {"futures", "tx"}:
        return side
    data = repo / "data_tw_futures"
    path = data / "taifex_contract_codes.csv"
    product_names = _contract_names(path, _file_key(path), _file_key(path.with_suffix(".manifest.json")))
    if kind == "tx":
        return {**side, "contract_name": product_names.get("TX")}
    from stockagent.data.tw_stock_futures_catalog import load_stock_futures_catalog

    names = load_stock_futures_catalog(data / "taifex_stock_futures_catalog.json").names
    stock_path = repo / "data_tw_public/stocks/symbols.csv"
    fallback_names = None
    positions = []
    for label, opening, closing, *rest in side["positions"]:
        product = _CONTRACT_LABEL.fullmatch(label)
        ticker = rest[0] if rest and isinstance(rest[0], str) and _UNDERLYING_SYMBOL.fullmatch(rest[0]) else None
        metadata = {}
        if product and (name := product_names.get(product[1])):
            metadata["contract_name"] = name
        if ticker:
            metadata["underlying_symbol"] = ticker
            name = names.get(ticker)
            if not name:
                if fallback_names is None:
                    fallback_names = _stock_names(stock_path, _file_key(stock_path))
                name = fallback_names.get(ticker)
            if name:
                metadata["underlying_name"] = name
        positions.append([label, opening, closing, metadata] if metadata else [label, opening, closing])
    return {**side, "positions": positions}


def _futures_labels(path, dates, universe, active):
    import numpy as np
    import polars as pl

    rows, slots = np.nonzero(active)
    if path is None or not len(rows):
        return {}
    generation = _file_key(path)
    coords = pl.DataFrame({"date": dates[rows], "symbol": universe[slots]}).with_columns(pl.col("date").cast(pl.Date))
    try:
        daily = pl.scan_parquet(path)
        schema = daily.collect_schema()
        ticker = (pl.when(pl.col("asset_class").is_in(["stock_future", "etf_future"]))
                  .then(pl.col("underlying_symbol")) if {"asset_class", "underlying_symbol"} <= set(schema.names())
                  else pl.lit(None))
        names = (daily.select("date", "symbol", "product", "contract", ticker.alias("ticker"))
                 .filter(pl.col("date").is_between(coords["date"].min(), coords["date"].max()))
                 .join(coords.lazy(), on=["date", "symbol"], how="inner", validate="1:1").collect())
    except (OSError, pl.exceptions.PolarsError):
        return {}
    if _file_key(path) != generation:
        return {}
    return {(day.isoformat(), slot): (f"{product} {contract}", ticker)
            for day, slot, product, contract, ticker in names.iter_rows()
            if product and contract}


def project_futures_days(path, dates, strategy, turnover, tx, symbol_source=None):
    """Use the source-bound account dates and saved whole-contract ledgers."""
    import numpy as np

    from stockagent.training.futures_account_artifact_contract import FUTURES_ACCOUNT_PREFIX as prefix
    from stockagent.data.tw_futures_margin import MARGIN_AUDIT_COLUMNS

    with np.load(path, allow_pickle=False) as archive:
        def saved(field):
            return archive[prefix + field]

        if (not np.array_equal(saved("dates"), dates)
                or not np.array_equal(saved("strategy_returns"), strategy)
                or saved("margin_audit_columns").tolist() != list(MARGIN_AUDIT_COLUMNS)):
            raise ValueError("daily holdings and reported return calendars differ")
        opening, residual, audit = (saved(field) for field in ("opening_quantities", "residual_quantities", "margin_audit"))
        universe, default, scales = (saved(field) for field in ("universe", "default", "equity_scale"))
        if (opening.shape != residual.shape or opening.shape != (len(dates), len(universe))
                or opening.dtype.kind not in "iu" or residual.dtype.kind not in "iu"
                or audit.shape != (len(dates), len(MARGIN_AUDIT_COLUMNS))
                or default.shape != dates.shape or scales.shape != dates.shape):
            raise ValueError("unbound daily futures account columns")
    active = (opening != 0) | (residual != 0)
    labels = _futures_labels(symbol_source, dates, universe, active)
    days = {}
    for i, day in enumerate(dates.astype(str).tolist()):
        before, _, marked, margin, end_margin, _, free, exposure, *_ = audit[i]
        end = 0.0 if scales[i] == 0 else _number(marked)
        positions = []
        for j in np.flatnonzero(active[i]):
            label, ticker = labels.get((day, universe[j]), (str(universe[j]), None))
            position = [label, int(opening[i, j]), int(residual[i, j])]
            if ticker:
                position.append(ticker)
            positions.append(position)
        month = str(tx["end_contract_months"][i])
        cost = _number(tx["transaction_and_settlement_cost_twd"][i])
        days[day] = {
            "strategy": {"currency": "TWD", "pnl": end - float(before) if end is not None and math.isfinite(before) else None,
                         "equity": end, "turnover": _number(turnover[i]), "margin": _number(end_margin),
                         "opening_margin": _number(margin), "free_collateral": _number(free),
                         "gross_exposure": _number(exposure), "default": bool(default[i]),
                         "position_kind": "futures", "positions": positions},
            "benchmark": {"currency": "TWD", "pnl": _number(tx["gross_pnl_twd"][i] - tx["transaction_and_settlement_cost_twd"][i]),
                          "equity": _number(tx["equity_twd"][i]), "cost": cost,
                          "deposit": _number(tx["external_deposit_twd"][i]),
                          "margin": _number(tx["peak_reserved_margin_twd"][i]),
                          "position_kind": "tx", "positions": [[month, 1]] if month else []},
            "account_only": not bool(tx["market_session_mask"][i]),
        }
    return days


def project_saved_positions(source, files, trace):
    """Project the recorded test history with the test symbol order and returns."""
    import numpy as np

    name = files.get("test_backtest.npz")
    symbols_file = files.get("test_backtest_symbols.json")
    if not name or not symbols_file:
        return {}
    raw = source.read(symbols_file, 4 * 1024**2)
    symbols = json.loads(raw) if raw else None
    if (not isinstance(symbols, list) or any(not isinstance(s, str) or not s or len(s) > 120 for s in symbols)
            or len(set(symbols)) != len(symbols)):
        return {}
    path = source.returns(name)
    if path is None:
        return {}
    dates, strategy, _ = trace
    dates = np.asarray(dates).astype("datetime64[ns]")
    session_days = dates.astype("datetime64[D]")
    if not np.array_equal(dates, session_days):
        return {}
    with np.load(path, allow_pickle=False) as archive:
        if (not np.array_equal(archive["dates"], dates)
                or not np.array_equal(archive["strategy_returns"], strategy)):
            return {}
        weights = archive["weights_history"]
        if weights.shape != (len(dates), len(symbols)) or not np.isfinite(weights).all():
            return {}
        mode = str(archive["execution_mode"].item()) if "execution_mode" in archive else ""
        # A dated futures archive uses slot identifiers and two whole-contract
        # snapshots. Its holdings come from the separately verified dated ledger.
        if "futures_account_ledger_abi" in archive:
            return {}
        stock_mode = mode in {"tw_day_trade", "tw_cash", "tw_overnight", "tw_cash_short"}
        shares = archive["shares_history"] if "shares_history" in archive and stock_mode else None
        if shares is not None and (shares.shape != weights.shape or not np.isfinite(shares).all()
                                   or not np.equal(shares, np.rint(shares)).all()):
            shares = None
        turnover = archive["turnovers"] if "turnovers" in archive else []
        ending = opening = None
        if mode == "tw_day_trade" and {"carry_initial_capital", "carry_segment_initial_nav", "equity_scale_history"} <= set(archive.files):
            equity = archive["equity_scale_history"] * float(archive["carry_initial_capital"].item())
            previous = np.r_[float(archive["carry_segment_initial_nav"].item()), equity[:-1]]
            if equity.shape == dates.shape and np.isfinite(equity).all() and np.allclose(
                    equity, previous * np.exp(strategy), rtol=2e-7, atol=0.001):
                ending, opening = equity, previous
    records = {}
    for i, day in enumerate(session_days.astype(str)):
        active = (weights[i] != 0)
        if shares is not None:
            active |= shares[i] != 0
        positions = [[symbols[j], float(weights[i, j]), int(shares[i, j]) if shares is not None else None]
                     for j in np.flatnonzero(active)]
        side = {"position_kind": "saved", "positions": positions,
                "turnover": _number(turnover[i]) if len(turnover) == len(dates) else None}
        if ending is not None:
            side.update(currency="TWD", equity=float(ending[i]), pnl=float(ending[i] - opening[i]))
        records[day] = {"strategy": side}
    return records


def read_training_backtest_day(run, fold, day, revision, *, history_root=None, live_root=None, repo=None):
    from stockagent.live import training_history as history
    from stockagent.live import training_monitor_detail as detail

    history_root = history.HISTORY_ROOT if history_root is None else history_root
    live_root = detail.detail_root() if live_root is None else live_root
    if history.RUN_KEY.fullmatch(run):
        result = history.read_history_experiment(run, fold, root=history_root, live_root=live_root)
        root, key = history_root, run
        if result and result["view"].get("continuous_tx"):
            original = _read_json(history_root / "runs" / f"{run}.json", limit=history.MAX_RUN_BYTES)
            key = original.get("live_key") or history.live_key_for_path(original.get("logical", ""))
            root = live_root
    else:
        result = detail.read_training_experiment(run, fold, root=live_root)
        root, key = live_root, run
    view = result.get("view") if result else None
    if (not view or view["selected_fold"] != fold or view.get("revision") != revision or not view.get("nav")
            or not any(row["fold"] == fold and row["state"] == "complete" for row in view["folds"])):
        return None
    facts = simple_returns_from_curves(view, day)
    if facts is None:
        return None
    projected = read_day_projection(root, key, fold, revision, day) if key else {}
    repo = repo if repo is not None else Path(__file__).resolve().parents[2]
    return {"contract": CONTRACT, "run": run, "fold": fold, "date": day, "revision": revision,
            "account_only": projected.get("account_only"),
            **{side: {**facts[side], **_named_positions(repo, projected.get(side, {}))}
               for side in ("strategy", "benchmark")}}
