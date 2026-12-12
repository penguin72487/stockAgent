"""One decision-visible representative for each cash-underlying futures signal."""
from __future__ import annotations

import json
from pathlib import Path
import numpy as np

from downloader.artifact_io import sha256_file
from stockagent.data.futures_feature_hierarchy import axis_hash
from stockagent.data.tw_stock_context_futures_portfolio import TW_STOCK_CONTEXT_FUTURES_MODEL_FEATURE_COLUMNS as COLUMNS

CONTRACT = "tw_futures_prior_front_liquid_issuer_score_v1"
ROUTED_SCORE_MODES = frozenset({"own_preferred", "own_half_preferred", "own_learned_preference"})
UNDERLYING = COLUMNS.index("cash_stock_underlying_panel_index")
TENOR = COLUMNS.index("taifex_days_to_tenor_key_log1p")
VOLUME = COLUMNS.index("taifex_volume_log1p")
CASH_REQUIREMENT = COLUMNS.index("current_one_contract_cash_requirement_twd")


def preferred_issuer_slots(features, mask, stocks):
    """Sort only visible contracts, using pre-decision fields and a stable slot tie."""
    if features.ndim != 3 or features.shape[:2] != mask.shape or features.shape[-1] < len(COLUMNS):
        raise ValueError("issuer route needs aligned dated futures features and mask")
    out = np.zeros(mask.shape, dtype=bool)
    for day, (row, visible) in enumerate(zip(features, mask, strict=True)):
        issuer = row[:, UNDERLYING]
        slots = np.flatnonzero(visible & np.isfinite(issuer) & (issuer >= 0) & (issuer < stocks))
        if not slots.size:
            continue
        ids = issuer[slots]
        if not np.equal(ids, np.floor(ids)).all():
            raise ValueError("fractional cash-underlying identifier")
        candidate = row[slots]
        tenor = candidate[:, TENOR]
        volume = candidate[:, VOLUME]
        cash = candidate[:, CASH_REQUIREMENT]
        order = np.lexsort((slots, np.where(np.isfinite(cash) & (cash > 0), cash, np.inf),
                            np.where(np.isfinite(volume), -volume, np.inf),
                            np.where(np.isfinite(tenor) & (tenor >= 0), tenor, np.inf), ids))
        sorted_ids = ids[order]
        first = np.r_[True, sorted_ids[1:] != sorted_ids[:-1]]
        out[day, slots[order[first]]] = True
    return out


def route_metadata(path, digest):
    path = Path(path)
    if sha256_file(path) != digest:
        raise ValueError("issuer route manifest identity changed")
    value = json.loads(path.read_bytes())
    if value.get("contract") != CONTRACT:
        raise ValueError("unknown issuer route data contract")
    return value


def load_preferred_slots(path, digest, *, stocks, slots):
    m = route_metadata(path, digest)
    if m["stocks"] != stocks or m["slots"] != slots:
        raise ValueError("issuer route model axes differ")
    member = Path(path).with_name("preferred.npy")
    if sha256_file(member) != m["packed_sha256"]:
        raise ValueError("issuer route payload identity changed")
    packed = np.load(member, allow_pickle=False)
    if packed.dtype != np.uint8 or packed.shape != (m["dates"], (slots + 7) // 8):
        raise ValueError("issuer route packed shape or dtype differs")
    return np.unpackbits(packed, axis=1, count=slots, bitorder="little").view(np.bool_)


def verify_attached_route(panel, config, *, snapshot_sha=None):
    f = getattr(getattr(config, "training", None), "financial_transformer", None)
    if getattr(f, "futures_underlying_score", None) not in ROUTED_SCORE_MODES:
        return
    m = route_metadata(f.futures_issuer_route_path, f.futures_issuer_route_sha256)
    if (axis_hash(np.asarray(panel.dates, dtype="datetime64[D]")) != m["date_sha256"]
            or axis_hash(panel.symbols) != m["symbol_sha256"]):
        raise ValueError("issuer route does not match the attached dates and stock ordering")
    if snapshot_sha is not None:
        if snapshot_sha != m["snapshot_sha256"]:
            raise ValueError("issuer route belongs to a different futures decision snapshot")
        return
    daily = panel.stock_context_futures_portfolio_daily
    saved = load_preferred_slots(f.futures_issuer_route_path, f.futures_issuer_route_sha256,
                                 stocks=len(panel.symbols), slots=daily.candidate_features.shape[1])
    if (axis_hash(daily.symbols) != m["slot_sha256"] or
            not np.array_equal(saved, preferred_issuer_slots(daily.candidate_features, daily.candidate_mask, len(panel.symbols)))):
        raise ValueError("rebuilt decision features disagree with the enrolled issuer route")
