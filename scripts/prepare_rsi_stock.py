"""Compact only the selected historical universe. No model weights or credentials enter this tape."""

import dataclasses
from pathlib import Path
import numpy as np
import torch
from downloader.artifact_io import atomic_write_json, sha256_file
from opportunity_stock import inputs, guard, compact_packed_day_trade_carry_session

OUT = Path("data_rsi_opportunity_20261221_v1") / "cash"


def main():
    torch.set_num_threads(1)
    panel, dates, ids, carry, rates = inputs()
    OUT.mkdir(exist_ok=True, parents=True)
    print(carry.release_id, carry.universe, [float(x[0]) for x in rates], flush=True)
    blocks = {}
    for year in range(2020, 2026):
        ix = np.flatnonzero(
            (dates >= np.datetime64(f"{year}-01-01"))
            & (dates < np.datetime64(f"{year + 1}-01-01"))
            & (dates >= np.datetime64("2020-03-02"))
        )
        path = OUT / f"{year}.pt"
        if not path.exists():
            daily = []
            for i in ix:
                q = carry.packed_session_loader(int(i))
                z = compact_packed_day_trade_carry_session(q)
                guard(
                    z.day == carry.day_at(int(i))
                    and z.entry_price.shape == (len(ids),),
                    "bad projected calendar",
                )
                daily.append(
                    {
                        f.name: (
                            getattr(z, f.name).clone()
                            if isinstance(getattr(z, f.name), torch.Tensor)
                            else getattr(z, f.name)
                        )
                        for f in dataclasses.fields(z)
                    }
                )
            keep = [
                "open_prices",
                "close_prices",
                "daily_volumes",
                "day_trade_eligible_mask",
                "day_trade_can_buy_open_mask",
                "day_trade_can_sell_open_mask",
                "day_trade_can_short_open_mask",
                "tradable_mask",
            ]
            bank = {
                k: torch.from_numpy(getattr(panel, k)[ix][:, ids].copy()) for k in keep
            }
            temp = path.with_suffix(".partial")
            torch.save(
                dict(
                    symbols=carry.universe,
                    source=carry.release_id,
                    fees=rates,
                    days=dates[ix].astype(str).tolist(),
                    sessions=daily,
                    arrays=bank,
                ),
                temp,
            )
            temp.replace(path)
        obj = torch.load(path, map_location="cpu", weights_only=True)
        guard(
            obj["source"] == carry.release_id
            and obj["symbols"] == carry.universe
            and obj["days"] == dates[ix].astype(str).tolist(),
            "reused input mismatch",
        )
        blocks[str(year)] = dict(
            rows=len(ix),
            size=path.stat().st_size,
            sha256=sha256_file(path),
            first=obj["days"][0],
            last=obj["days"][-1],
        )
        print(year, blocks[str(year)], flush=True)
    atomic_write_json(
        OUT / "manifest.json",
        dict(source=carry.release_id, symbols=carry.universe, blocks=blocks),
    )


if __name__ == "__main__":
    main()
