"""Contract for dated intraday and overnight forecasts used by the futures account."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np

from downloader.artifact_io import sha256_file
from stockagent.data.futures_feature_hierarchy import axis_hash

CONTRACT = "tw_prior_listed_futures_prequential_session_opportunity_v1"
CHANNELS = ("intraday_residual_mean_pct", "overnight_residual_mean_pct",
            "intraday_residual_scale_pct", "overnight_residual_scale_pct")


def read_manifest(path, digest):
    path = Path(path)
    if not digest or sha256_file(path) != digest:
        raise ValueError("futures opportunity manifest changed")
    manifest = json.loads(path.read_bytes())
    if manifest["contract"] != CONTRACT or tuple(manifest["channels"]) != CHANNELS:
        raise ValueError("unsupported futures opportunity contract")
    return manifest


def load_values(path, digest, slot_count):
    manifest = read_manifest(path, digest)
    source = Path(path).parent / "forecasts.npy"
    if sha256_file(source) != manifest["forecasts_sha256"]:
        raise ValueError("futures opportunity forecasts changed")
    values = np.load(source, mmap_mode="c", allow_pickle=False)
    if values.shape != (manifest["days"], slot_count, len(CHANNELS)) or values.dtype != np.float16:
        raise ValueError("futures opportunity axes or precision changed")
    return values


def verify_attached_horizon(panel, config, *, snapshot_sha=None):
    # The calendar-only loader also serves account audits without a policy.
    f = getattr(getattr(config, "training", None), "financial_transformer", None)
    if getattr(f, "futures_horizon_manifest_path", None) is None:
        return
    manifest = read_manifest(f.futures_horizon_manifest_path, f.futures_horizon_manifest_sha256)
    daily = panel.stock_context_futures_portfolio_daily
    dates = np.asarray(daily.dates).astype("datetime64[D]")
    if (axis_hash(dates) != manifest["date_sha256"] or axis_hash(daily.symbols) != manifest["slot_sha256"]
            or not np.array_equal(np.asarray(panel.dates).astype("datetime64[D]"), dates)):
        raise ValueError("futures opportunity axes differ from the attached panel")
    if snapshot_sha is not None:
        if snapshot_sha != manifest["snapshot_sha256"]:
            raise ValueError("futures opportunity clock or prepared snapshot differs")
    else:
        trading = config.trading
        for name, path in (("entries", trading.tw_futures_portfolio_entry_clock_path),
                           ("opening", trading.tw_futures_portfolio_opening_reference_path)):
            if sha256_file(path) != manifest["sources"][name]["sha256"]:
                raise ValueError(f"futures opportunity {name} source differs")
