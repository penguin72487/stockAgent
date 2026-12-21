"""Source-bound repairs for the four failed books. No execution inferred from missing evidence."""

import polars as pl
from pathlib import Path
from stockagent.data.tw_futures_community_rpt import (
    pin_community_rpt_inventory,
    read_community_rpt_day,
)
from prepare_rsi_opportunity import (
    BASE,
    CLOCK,
    TARGET,
    load,
    need,
    check,
    tx_axis,
    open_tick,
    EVENT_MINUTES,
    sha256_file,
    atomic_write_json,
    atomic_write_parquet,
)


def main():
    original = TARGET / "tx-scheduled.parquet"
    check(original, "47df72357c4a882c3844a1e7dbc446c2bde277887e3d70d8421f00b7e3f683e1")
    source = load(CLOCK / "0845/manifest.json")["sources"]["historical_source"][
        "community_rpt_supplement"
    ]["inventory"]
    inv = check(
        BASE / Path(source["path"]).relative_to("/root/stockAgent"), source["sha256"]
    )
    current = pl.read_parquet(original)
    missing = current.filter(pl.col("evidence") != "verified")["date"].to_list()
    secondary = {x["date"]: x for x in pin_community_rpt_inventory(inv, missing)[0]}
    from stockagent.data.tw_futures_official_block_details import (
        read_official_block_details,
    )

    bound = load(CLOCK / "0845/manifest.json")["sources"]["historical_source"][
        "community_rpt_supplement"
    ]["official_block_details"]
    dp = check(
        TARGET / "block-source" / Path(bound["path"]).relative_to("/root/stockAgent"),
        bound["sha256"],
    )
    eligible = load(dp)["requested_dates"]
    details, _ = read_official_block_details(
        dp, [day for day in missing if str(day) in eligible]
    )
    axis, primary = tx_axis()
    rows = current.to_dicts()
    receipt = []
    for i in range(len(rows)):
        entry = rows[i]
        if entry["evidence"] == "verified":
            continue
        day = str(entry["date"])
        expected = axis.filter(pl.col("date") == entry["date"])
        need(
            expected.height == 1
            and expected["physical_contract"][0] == entry["physical_contract"],
            "ambiguous contract",
        )
        detail = dict(
            day=day, contract=entry["physical_contract"], old=entry["evidence"]
        )
        if day == "2013-12-25":
            item = primary[day].copy()
            for k in ("path", "receipt_path"):
                item[k] = item[k].replace(
                    "preparation_sources/stock_futures_history2011_20261021_v5",
                    "complement",
                )
            bars, status = open_tick((expected, item))
            if status == "verified":
                entry.update(bars=bars, evidence="verified_finmind_relocated")
        elif day in secondary:
            try:
                data, admitted, _, proof = read_community_rpt_day(
                    secondary[day], expected, official_block_details=details.get(day)
                )
                detail["diagnostic"] = proof["contract_day_diagnostics"]
                if admitted.height == 1:
                    by_min = {r["minute"]: r for r in data.to_dicts()}
                    bars = [
                        [
                            float(by_min[m][k])
                            for k in ("vwap", "high", "low", "close", "volume")
                        ]
                        if m in by_min
                        else [0.0] * 5
                        for m in EVENT_MINUTES
                    ]
                    entry.update(
                        bars=bars,
                        evidence="verified_community_daily_reconciled",
                        source_sha=secondary[day]["sha256"],
                    )
            except ValueError as e:
                detail["reason"] = str(e)[:300]
        else:
            detail["reason"] = "no authenticated supplemental book"
        detail["new"] = entry["evidence"]
        print(detail, flush=True)
        receipt.append(detail)
    path = TARGET / "tx-final.parquet"
    atomic_write_parquet(path, pl.DataFrame(rows, infer_schema_length=None))
    atomic_write_json(
        TARGET / "tx-final.json",
        dict(
            sha256=sha256_file(path),
            primary=sha256_file(original),
            supplement=source["sha256"],
            blocks=bound["sha256"],
            receipt=receipt,
        ),
    )


if __name__ == "__main__":
    main()
