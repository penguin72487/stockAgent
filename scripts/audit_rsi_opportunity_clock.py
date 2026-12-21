"""Training-owned eligibility audit. Categories use raw coverage, then window and order rules."""

from pathlib import Path
import os
import json
from datetime import date
import numpy as np
import polars as pl
import torch

if __package__:
    from scripts import run_rsi_inventory as prior
else:
    import run_rsi_inventory as prior

PARENT = "d6c20de9688b89741387bab59c8664504c5f9be77a10d4d887efa1fe03eab679"
CLOCK = "data_tw_index_futures/training_prepared/tw_futures_universe765_20261027_v1/execution_existing_source_v22_20261120_v2"


def counts(raw, x, candidate):
    statuses = raw["status"].to_numpy()
    trade = raw["entry_volume"].to_numpy()
    total = raw["outright_volume"].fill_null(-1).to_numpy()
    real = raw["official_row_observed"].fill_null(False).to_numpy()
    current = x[:, 1] > 0.5
    volume = x[:, 8]
    buy = x[:, 18] > 0.5
    sell = x[:, 19] > 0.5
    available = candidate.copy()

    def cut(mask):
        val = int((mask & available).sum())
        available[mask] = False
        return val

    result = dict(
        candidates=int(candidate.sum()), print_flag=int((candidate & current).sum())
    )
    result["waterfall"] = dict(
        unknown_source=cut(statuses == "unverified_execution_quarantined"),
        no_daily_row=cut((statuses == "daily_not_executable") & ~real),
        no_outright=cut((statuses == "daily_not_executable") & (total == 0)),
        other_daily_ineligible=cut(statuses == "daily_not_executable"),
        no_window_print=cut(statuses == "verified_no_window_trade"),
        rule_blocked=cut(~current),
        sub_lot=cut(trade < 2),
        capacity=cut(volume < 1),
        price_blocked=cut(~buy & ~sell),
        one_side=cut(buy ^ sell),
        both_sides=cut(buy & sell),
    )
    assert (
        not available.any()
        and sum(result["waterfall"].values()) == result["candidates"]
    )
    result["positive_capacity"] = int(
        (candidate & current & (volume >= 1) & (buy | sell)).sum()
    )
    result["at_least_one_sell"] = int(
        (candidate & current & (volume >= 1) & sell).sum()
    )
    result["at_least_one_buy"] = int((candidate & current & (volume >= 1) & buy).sum())
    return result


def main():
    torch.set_num_threads(1)
    root = Path(os.environ["HOME_REPO"])
    r = prior.seal()
    prior.need(prior.t.digest(r) == PARENT, "unrecognized parent")
    data = prior.throughput.ParallelSource(r["tape"])
    out = Path(os.environ["ACT"])
    dates = data.days[:1972]
    summary = {}
    table = None
    for c in prior.CLOCKS:
        meta = prior.t.read(root / r["tape"]["source"] / c / "manifest.json")[
            "metadata"
        ]
        base = root / CLOCK / c
        manifest = prior.t.read(base / "manifest.json")
        p = Path(meta["source_path"])
        if table is None:
            assert prior.t.sha256_file(p) == manifest["source_daily_sha256"]
            if __package__:
                from stockagent.data.tw_futures_holiday_flat_scope import (
                    read_flat_holiday_scope,
                    flat_holiday_entry_scope,
                )
            else:
                from tw_futures_holiday_flat_scope import (
                    read_flat_holiday_scope,
                    flat_holiday_entry_scope,
                )
            scope_path = (
                root
                / "data_tw_index_futures/research/v5_holiday_existing_source_scope_20261122_v1/manifest.json"
            )
            contract = meta["decision_clock_contract"]
            assert (
                prior.t.sha256_file(scope_path)
                == contract["holiday_exclusion_scope_sha256"]
            )
            missing = prior.t.read(scope_path)["outputs"]["excluded_account_days"]
            omitted = pl.read_parquet(scope_path.parent / missing["path"])
            scope = read_flat_holiday_scope(
                scope_path,
                contract["holiday_exclusion_scope_sha256"],
                data.days,
                required_exclusions=set(map(str, omitted["account_date"])),
            )
            rules = Path(meta["margin_rules_path"])
            assert prior.t.sha256_file(rules) == manifest["source_rules_sha256"]
            denied, _ = flat_holiday_entry_scope(scope, daily_path=p, rules_path=rules)
            table = (
                pl.scan_parquet(p)
                .filter(
                    pl.col("date").is_between(date(2011, 1, 3), date(2018, 12, 28))
                    & ~pl.col("accounting_only_date")
                )
                .select(
                    "date",
                    "symbol",
                    "physical_contract",
                    "portfolio_slot",
                    "asset_class",
                    "outright_volume",
                    "official_row_observed",
                    "official_reason",
                    "previous_volume",
                    "same_contract_as_previous_session",
                    "executable",
                    "observed_open",
                    "observed_close",
                    "official_expiry",
                    "product",
                )
                .collect()
            )
        assert (
            prior.t.sha256_file(base / "entries.parquet")
            == manifest["entries_sha256"]
            == meta["decision_clock_contract"]["entries_sha256"]
        )
        raw = table.join(
            pl.scan_parquet(base / "entries.parquet")
            .filter(pl.col("date") <= date(2018, 12, 28))
            .collect(),
            on=["date", "symbol", "physical_contract"],
            how="left",
            validate="1:1",
        )
        i = dates.searchsorted(raw["date"].to_numpy())
        j = raw["portfolio_slot"].to_numpy() - 1
        assert (
            np.array_equal(dates[i], raw["date"].to_numpy())
            and (j >= 0).all()
            and raw["status"].null_count() == 0
        )
        m, _ = data.market("fit", c)
        full = m.observed.eligible.numpy()
        eligible = full[i, j]
        assert full.sum() == eligible.sum() and len(
            np.unique(i * full.shape[1] + j)
        ) == len(i)
        x = m.execution.numpy()[i, j]
        flags = counts(raw, x, eligible)
        active = raw.filter(pl.Series(eligible)).with_columns(
            pl.Series("_current", x[eligible, 1] > 0.5),
            pl.col("previous_volume").fill_null(-1).clip(-1, 2).alias("prior_capped2"),
            pl.col("outright_volume").fill_null(-1).clip(-1, 2).alias("daily_capped2"),
            (pl.col("observed_open").is_finite() & (pl.col("observed_open") > 0))
            .fill_null(False)
            .alias("open_ok"),
            (pl.col("observed_close").is_finite() & (pl.col("observed_close") > 0))
            .fill_null(False)
            .alias("close_ok"),
            (pl.col("date") == pl.col("official_expiry")).alias("expiry"),
        )
        dimensions = [
            "status",
            "official_reason",
            "executable",
            "open_ok",
            "close_ok",
            "same_contract_as_previous_session",
            "prior_capped2",
            "daily_capped2",
            "expiry",
        ]
        flags["unavailable"] = (
            active.filter(
                (pl.col("status") == "daily_not_executable")
                | ((pl.col("status") == "observed_minute") & ~pl.col("_current"))
            )
            .group_by(dimensions)
            .len()
            .sort("len", descending=True)
            .to_dicts()
        )
        flags["verified_absence"] = (
            active.filter(pl.col("status") == "verified_no_window_trade")
            .group_by("official_reason", "daily_capped2")
            .len()
            .sort("len", descending=True)
            .to_dicts()
        )
        observed = active.filter(pl.col("status") == "observed_minute")
        refused = observed.filter(~pl.col("_current"))
        allowed = observed.filter(pl.col("_current"))
        keys = ["date", "symbol", "physical_contract"]
        flags["holiday_scope"] = dict(
            omissions=len(scope.excluded_dates),
            matched_blocked=refused.join(denied, on=keys, how="semi").height,
            permitted_but_denied=allowed.join(denied, on=keys, how="semi").height,
            single_print_blocked=refused.filter(pl.col("entry_volume") == 1).height,
            raw_rules_sha256=manifest["source_rules_sha256"],
            contract=contract["holiday_entry_policy"],
        )
        flags["source_statuses"] = (
            raw.filter(pl.Series(eligible))
            .group_by("status")
            .len()
            .sort("status")
            .to_dicts()
        )
        flags["calendar_days"] = len(np.unique(i[eligible]))
        flags["products"] = int(raw["product"].filter(pl.Series(eligible)).n_unique())
        flags["cross_product_clock_gaps"] = int(
            (raw["status"] == "unverified_execution_quarantined").sum()
        )
        flags["decision"] = meta["decision_clock_contract"]["decision_time"]
        flags["start"] = meta["decision_clock_contract"]["window_start_minute"]
        flags["end"] = meta["decision_clock_contract"]["window_end_minute"]
        summary[c] = flags
        print(c, flags, flush=True)
    data.stable()
    prior.t.persist(
        out / "eligibility-scope.json",
        dict(through=str(dates[-1]), release=PARENT, clocks=summary),
    )


if __name__ == "__main__":
    main()
