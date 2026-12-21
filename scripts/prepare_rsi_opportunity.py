"""Offline inventory of observations, clock attrition, and verified intraday input generation."""

from __future__ import annotations
import json
import os
from pathlib import Path
from datetime import date
import argparse
from concurrent.futures import ThreadPoolExecutor
import numpy as np
import polars as pl
from downloader.artifact_io import sha256_file, atomic_write_json, atomic_write_parquet
from stockagent.data.tw_futures_decision_clock import bind_entry_specifications
from stockagent.data.tw_futures_finmind_ticks import read_bulk_stock_tick_day
from stockagent.data.tw_stock_futures_minute import EVENT_MINUTES
from stockagent.research.taifex_transaction_tax import stock_index_futures_tax_rate

BASE = Path(
    "artifacts/operations/vast-57313961-pre-destroy-staging/historical-research-inputs"
)
TARGET = Path("data_rsi_opportunity_20261221_v1")
TAPE = Path(
    "data_tw_index_futures/training_cache/dated_futures_prior_capacity_cap10m_20261130_v1"
)
CLOCK = Path(
    "data_tw_index_futures/training_prepared/tw_futures_universe765_20261027_v1/execution_existing_source_v22_20261120_v2"
)
PINS = {
    "0845": "cc9f31961f1a50ea0d71f4001577ccacc340f14ac5555ba3dbf4c4c852a26874",
    "0900": "e06d2267049f3291285536ada02760dc74f77b1415a892a1674e94f299a50060",
}
KEY = ["date", "physical_contract"]


def need(x, s):
    if not x:
        raise ValueError(s)


def load(p):
    return json.loads(p.read_bytes())


def check(p, s):
    need(sha256_file(p) == s, str(p))
    return p


def resolve(c):
    tape = load(check(TAPE / c / "manifest.json", PINS[c]))
    m = load(CLOCK / c / "manifest.json")
    need(
        m["entries_sha256"]
        == tape["metadata"]["decision_clock_contract"]["entries_sha256"],
        "clock changed",
    )
    return tape, m


def daily():
    tape, m = resolve("0845")
    path = check(Path(tape["metadata"]["source_path"]), m["source_daily_sha256"])
    return pl.scan_parquet(path).filter(
        pl.col("date").is_between(date(2011, 1, 3), date(2025, 12, 31))
        & ~pl.col("accounting_only_date")
    )


def tx_axis():
    tape, m = resolve("0845")
    spec = check(
        CLOCK / "0845/entry_specifications/specifications.parquet",
        m["entry_specifications"]["data_sha256"],
    )
    # Select the nearest standard monthly TX with expiry strictly later than this date. Never select on realized fills.
    raw = (
        daily()
        .filter(
            (pl.col("product") == "TX")
            & pl.col("contract").str.contains("^[0-9]{6}$")
            & (pl.col("official_expiry") > pl.col("date"))
        )
        .select(
            "date",
            "product",
            "contract",
            "asset_class",
            "physical_contract",
            "symbol",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "executable",
            "outright_volume",
            "tenor_rank",
            "official_expiry",
            "previous_volume",
            "previous_settlement",
            "taifex_settlement_logret_1d",
            "portfolio_slot",
        )
        .sort(["date", "contract"])
        .unique("date", keep="first", maintain_order=True)
        .collect()
    )
    expected = bind_entry_specifications(raw, pl.read_parquet(spec))
    from stockagent.data.tw_stock_futures_repair import apply_block_evidence
    from contextlib import chdir

    block = m["sources"]["historical_source"]["block_manifest"]
    with chdir(BASE):
        expected, _ = apply_block_evidence(
            expected, check(Path(block["path"]), block["sha256"])
        )
    return expected, {
        i["date"]: i for i in m["sources"]["historical_source"]["objects"]
    }


def open_tick(pair):
    row, original = pair
    day = str(row["date"][0])
    item = dict(original)
    for key in ("path", "receipt_path"):
        p = Path(item[key])
        item[key] = str(BASE / p.relative_to("/root/stockAgent"))
    bars, cov, _ = read_bulk_stock_tick_day(item, row, asset_scope="all_twd")
    if not cov["verified"].all():
        return None, "book_unreconciled"
    found = {
        v["minute"]: v
        for v in bars.filter(pl.col("minute").is_in(EVENT_MINUTES)).to_dicts()
    }
    return [
        [float(found[k][col]) for col in ("vwap", "high", "low", "close", "volume")]
        if k in found
        else [0.0] * 5
        for k in EVENT_MINUTES
    ], "verified"


def tick_worker(pair):
    try:
        return open_tick(pair)
    except (FileNotFoundError, KeyError, ValueError, OSError) as err:
        return None, type(err).__name__ + " " + str(err)[:176]


def prepare_tx(preview):
    axis, objs = tx_axis()
    need(axis.height > 3600, "short TX axis")
    pairs = [(axis.slice(j, 1), objs[str(day)]) for j, day in enumerate(axis["date"])]
    print("row count", len(pairs), flush=True)
    if preview:
        for k in (15, 755, 1928, 2721, 3479):
            row, obj = pairs[k]
            print(k, obj["date"], obj["path"][:88], tick_worker((row, obj))[1])
        return
    TARGET.mkdir(exist_ok=True)
    rows = []
    with ThreadPoolExecutor(8) as workers:
        for j, (bars, status) in enumerate(workers.map(tick_worker, pairs)):
            v = axis.row(j, named=True)
            item = objs[str(v["date"])]
            rows.append(
                dict(
                    date=v["date"],
                    physical_contract=v["physical_contract"],
                    slot=v["portfolio_slot"] - 1,
                    product=v["product"],
                    prior_contracts=v["previous_volume"],
                    prior_move=v["taifex_settlement_logret_1d"],
                    fee=60.0,
                    tax=stock_index_futures_tax_rate(v["date"]),
                    multiplier=v["spec_contract_multiplier"],
                    evidence=status,
                    source_sha=item["sha256"],
                    bars=bars,
                )
            )
            if j % 300 == 0:
                print("read", j, flush=True)
    path = TARGET / "tx-scheduled.parquet"
    df = pl.DataFrame(rows, infer_schema_length=None)
    print(
        df.group_by("evidence").len().sort("len", descending=True).head(6).to_dicts(),
        flush=True,
    )
    atomic_write_parquet(path, df)
    atomic_write_json(
        TARGET / "tx-proof.json",
        dict(
            sha256=sha256_file(path),
            source=sha256_file(CLOCK / "0845/manifest.json"),
            rows=len(rows),
            events=list(EVENT_MINUTES),
            through=str(rows[-1]["date"]),
        ),
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["preview", "tx"])
    args = p.parse_args()
    prepare_tx(args.mode == "preview")
