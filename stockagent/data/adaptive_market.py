"""Immutable source-session addresses for the adaptive stock and futures actor."""
from dataclasses import replace
import json
from pathlib import Path

import numpy as np

from downloader.artifact_io import sha256_file
from stockagent.data.futures_feature_hierarchy import axis_hash

CONTRACT = "tw_anonymous_multiscale_event_response_v1"
SOURCE = "anonymous_price_event_suffix_v1"
ADDRESS = "adaptive_completed_source_row"
GAP = "next_session_open_gap_logret"


def checked_source(path, digest):
    path = Path(path)
    if sha256_file(path) != digest:
        raise ValueError("adaptive manifest digest changed")
    metadata = json.loads(path.read_bytes())
    dates = np.asarray(metadata["dates"], dtype="datetime64[D]")
    if (metadata.get("contract") != SOURCE or metadata.get("inputs") != 14726
            or len(dates) < 2 or np.isnat(dates).any() or not (dates[1:] > dates[:-1]).all()
            or metadata["horizons"] != [1 << i for i in range(len(metadata["horizons"]))]
            or not metadata["horizons"] or metadata["features"] != 19 + len(metadata["horizons"])):
        raise ValueError("invalid adaptive source schema, time scale or calendar")
    return metadata, dates


def load_arrays(path, digest, stocks):
    meta, dates = checked_source(path, digest)
    arrays = []
    for name, shape in (("values", (len(dates), stocks, meta["features"])), ("market", (len(dates), 8))):
        p = Path(path).parent / (name + ".npy")
        if sha256_file(p) != meta["arrays"][name]["sha256"]:
            raise ValueError("adaptive values changed: " + name)
        x = np.load(p, allow_pickle=False, mmap_mode="c")
        if x.dtype != np.float32 or x.shape != shape:
            raise ValueError("adaptive observation axes changed")
        arrays.append(x)
    return arrays


def attach_panel(panel, config):
    """The ordinary exchange dataset selects t-1. Only the stock auction gap can refer to t."""
    f = config.training.financial_transformer
    meta, axis = checked_source(f.adaptive_market_manifest_path, f.adaptive_market_manifest_sha256)
    if meta["execution"] != config.trading.execution_mode:
        raise ValueError("adaptive input belongs to another execution mode")
    days = np.asarray(panel.dates, dtype="datetime64[D]")
    ids = np.searchsorted(axis, days)
    if (axis_hash(panel.symbols) != meta["symbol_sha256"] or not len(days)
            or ids[-1] >= len(axis) or not np.all(np.diff(ids) == 1)
            or not np.array_equal(axis[ids], days)):
        raise ValueError("adaptive source and executable panel ordering/calendar differ")
    # The row key is a lossless FP32 integer, never fed to a learned projection.
    if len(axis) >= 2**24:
        raise ValueError("source address cannot be represented exactly")
    keys = np.stack((ids // 128, ids % 128), axis=-1).astype("f4")
    pointer = np.broadcast_to(keys[:, None], (len(days), len(panel.symbols), 2))
    names = [ADDRESS + "_hi", ADDRESS + "_lo"]
    if config.trading.execution_mode == "tw_day_trade" and config.data.day_trade_open_feature:
        if GAP not in panel.feature_names:
            raise ValueError("missing scheduled opening channel in stock panel")
        gap = panel.features[:, :, panel.feature_names.index(GAP)]
        pointer = np.concatenate([pointer, np.nan_to_num(gap, copy=True)[..., None]], axis=2)
        names.append(GAP)
    return replace(panel, features=pointer, feature_names=names)


def verify_snapshot(panel, config, snapshot_sha):
    f = config.training.financial_transformer
    meta, axis = checked_source(f.adaptive_market_manifest_path, f.adaptive_market_manifest_sha256)
    daily = panel.stock_context_futures_portfolio_daily
    dates = np.asarray(daily.dates, dtype="datetime64[D]")
    start = meta["first_row"] + 1
    if (snapshot_sha is None or meta["snapshot_sha256"] != snapshot_sha
            or axis_hash(dates) != meta["date_sha256"]
            or not np.array_equal(dates, axis[start:start + meta["decision_rows"]])
            or not np.array_equal(dates, panel.dates)
            or axis_hash(daily.symbols) != meta["slot_sha256"]
            or meta["slot_count"] != config.data.tw_futures_portfolio_slot_count):
        raise ValueError("adaptive futures require the registered calendar, clock and physical slots")
