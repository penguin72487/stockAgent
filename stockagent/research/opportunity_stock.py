"""Independent numerical models use the prior verified TWD stock physical FIFO source."""

import json
from pathlib import Path
from types import SimpleNamespace
import numpy as np
import torch
import yaml
from stockagent.data.panel_cache import array_content_fingerprint
from stockagent.data.tw_day_trade_carry_source import (
    build_prepared_day_trade_carry_source,
    compact_packed_day_trade_carry_session,
)
from stockagent.backtest.tw_execution import (
    TaiwanFeeSchedule,
    commission_rebate_rate_vector,
    gross_fee_rate_vectors,
)
from downloader.artifact_io import sha256_file

ROOT = Path("data_tw_adaptive_information_20261214_v1")
CFG = Path(
    "artifacts/markets/tw_rsi_composition_20261221_v2/configs/cash0900-state_compose.yaml"
)
RELEASE = "tw-day-trade-carry:e4ebe5424463d54d5ee968ae76590392b414ce842c3581e1dcf0f4b84a83b2d5"


def guard(ok, s):
    if not ok:
        raise ValueError(s)


def inputs():
    guard(
        sha256_file(CFG)
        == "9c3527b6c0dcd29480be79211fe6339ba35cbde40093aa84d3f8d06be6309d99",
        "different trading spec",
    )
    cfg = yaml.safe_load(CFG.read_bytes())
    meta = ROOT / "cash-cache/panel_cache_v2/meta.json"
    guard(
        sha256_file(meta)
        == "c553eb2577a1bb7dac3748f8a6e5a0aaa12eee2835d824dbbcf0dca43fbd73e1",
        "unbound cache",
    )
    doc = json.loads(meta.read_bytes())
    symbols = json.loads((meta.parent / doc["symbols_file"]).read_bytes())

    def read(k):
        ref = doc["arrays"][k]
        x = np.load(meta.parent / ref["file"], mmap_mode="r", allow_pickle=False)
        guard(
            array_content_fingerprint(x) == ref["content_fingerprint"], "bad input " + k
        )
        return x

    fields = [
        "dates",
        "open_prices",
        "close_prices",
        "daily_volumes",
        "corporate_action_avoidance_mask",
        "unresolved_corporate_action_mask",
        "force_exit_mask",
        "day_trade_can_buy_open_mask",
        "day_trade_can_sell_open_mask",
        "day_trade_can_short_open_mask",
        "day_trade_eligible_mask",
        "tradable_mask",
    ]
    panel = SimpleNamespace(symbols=symbols, **{k: read(k) for k in fields})
    training = cfg["training"]
    q = cfg["trading"]
    d = cfg["data"]
    cache = Path(d["day_trade_minute_execution_cache_dir"])
    path = cache / ("physical-" + RELEASE.split(":")[1]) / "manifest.json"
    guard(
        sha256_file(path)
        == "0beea372f4644ea036d9a4ae603892b268396fda647b5cedff1a88577572da5b",
        "changed physical manifest",
    )
    carry = build_prepared_day_trade_carry_source(
        panel=panel,
        minute_root=d["day_trade_minute_execution_root"],
        public_feature_path=d["day_trade_physical_public_feature_path"],
        cache_dir=cache,
        allow_daily_proxy=d["day_trade_minute_execution_allow_daily_proxy"],
        daily_proxy_price_policy=d[
            "day_trade_minute_execution_daily_proxy_price_policy"
        ],
        corporate_action_mode=q["tw_corporate_action_mode"],
        terminal_liquidation_unlimited_capacity=q[
            "tw_day_trade_terminal_liquidation_unlimited_capacity"
        ],
        short_limit_up_penalty_rate=q["tw_day_trade_short_limit_up_penalty_rate"],
        entry_remainder_policy=q["tw_day_trade_entry_remainder_policy"],
        subscription_right_policy=q["tw_day_trade_subscription_right_policy"],
        sparse_event_slots=training["day_trade_sparse_event_slots"],
    )
    guard(
        carry.release_id == RELEASE and carry.universe == tuple(symbols),
        "unexpected physical ABI",
    )
    dates = panel.dates.astype("datetime64[D]")
    pre = (dates >= np.datetime64("2019-01-01")) & (dates < np.datetime64("2020-01-01"))
    # Freeze the cash universe before the first training example, independent of future returns.
    stock = np.array(
        [len(s) == 4 and s.isnumeric() and int(s) >= 1100 for s in symbols]
    )
    liquid = np.nan_to_num(panel.daily_volumes[pre] * panel.close_prices[pre], nan=0.0)
    ranks = np.where(
        stock & ((panel.day_trade_eligible_mask[pre]).sum(0) >= 200),
        np.median(liquid, axis=0),
        0.0,
    )
    ids = np.sort(np.argsort(-ranks, kind="stable")[:32])
    guard(np.min(ranks[ids]) > 0, "missing pre-fit universe")
    names = tuple(symbols[i] for i in ids)
    fee = TaiwanFeeSchedule(
        **{
            k: q["tw_" + k]
            for k in (
                "commission_rate",
                "commission_discount",
                "commission_rebate_timing",
                "stock_sell_tax",
                "etf_sell_tax",
                "day_trade_stock_sell_tax",
                "day_trade_etf_sell_tax",
                "minimum_commission",
                "commission_rounding",
                "tax_rounding",
                "cash_lot_size",
            )
        },
        settlement_lag_sessions=2,
        day_trade_default_lot_size=q["tw_day_trade_lot_size"],
    )
    buy, sell = gross_fee_rate_vectors(names, "tw_day_trade", fee_schedule=fee)
    _, normal = gross_fee_rate_vectors(names, "tw_cash", fee_schedule=fee)
    rebate = commission_rebate_rate_vector(names, "tw_day_trade", fee_schedule=fee)
    rates = [
        torch.as_tensor(v, dtype=torch.float64) for v in (buy, sell, normal, rebate)
    ]
    return panel, dates, ids, carry.project_universe(names), rates
