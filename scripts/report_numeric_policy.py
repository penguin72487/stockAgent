"""Export complete research-only net curves, preserving session dates and the 2025 account reset."""

from __future__ import annotations
import argparse
import csv
import json
from pathlib import Path
import sys

import numpy as np

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.check_rsi_trading import audit, read


def export(root, config, out):
    proof = audit(root, config)
    report = read(root / "report.json")
    out.mkdir(parents=True, exist_ok=True)
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates
    import matplotlib.ticker as mtick

    chosen = proof["chosen_by_2024"]
    fig, axes = plt.subplots(
        2,
        2,
        figsize=(11, 5.4),
        dpi=145,
        sharex="col",
        layout="constrained",
        gridspec_kw={"height_ratios": [2, 1]},
    )
    records = 0
    with (out / "daily.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            [
                "model",
                "clock",
                "period",
                "date",
                "daily_net_log",
                "wealth_in_period",
                "drawdown_in_period",
                "long_inventory",
                "short_inventory",
                "decision_lots_sha256",
            ]
        )
        for j, (name, dataset, start) in enumerate(
            [
                ("validation", "development", config["fit"][2]),
                ("retrospective", "review", 0),
            ]
        ):
            cases = report[name]
            for kind in cases:
                file = root / dataset / (cases[kind]["policy_id"] + ".json")
                obs = read(file)["record"]["arms"]
                for k, clock in enumerate(config["clocks"]):
                    arm = obs[clock]
                    dates = arm["dates"][start:]
                    r = np.array(arm["log_returns"][start:])
                    nav = np.exp(np.cumsum(r))
                    dd = nav / np.maximum.accumulate(np.r_[1.0, nav])[1:] - 1.0
                    for i, date in enumerate(dates):
                        writer.writerow(
                            [
                                kind,
                                clock,
                                name,
                                date,
                                float(r[i]),
                                float(nav[i]),
                                float(dd[i]),
                                arm["long"][start + i],
                                arm["short"][start + i],
                                arm["decision_lots"][start + i],
                            ]
                        )
                        records += 1
                    if kind == chosen:
                        color = ("#076997", "#be4a25")[k]
                        for a, values in zip(axes[:, j], (nav - 1, dd), strict=True):
                            a.plot(
                                np.array(dates, dtype="datetime64[D]"),
                                values,
                                lw=1.3,
                                color=color,
                                label=clock[:2] + ":" + clock[2:],
                            )
            axes[0, j].set_title(
                ["2024 H2   /   Validation", "2025   /   Historical review"][j],
                fontsize=11,
                loc="left",
            )
            axes[1, j].xaxis.set_major_locator(
                mdates.MonthLocator(interval=2 if j else 1)
            )
            axes[1, j].xaxis.set_major_formatter(mdates.DateFormatter("%b"))
            for ax in axes[:, j]:
                ax.axhline(0, lw=0.7, color="#5c6870")
                ax.yaxis.set_major_formatter(mtick.PercentFormatter(xmax=1, decimals=0))
                ax.grid(axis="y", color="#e2e8ed", lw=0.6)
                ax.spines[["top", "right", "left"]].set_visible(False)
                ax.tick_params(axis="both", length=0, pad=5, labelsize=8)
                ax.margins(x=0.01)
    if chosen != "cash":
        axes[0, 0].set_ylabel("Net return")
        axes[1, 0].set_ylabel("Drawdown")
        axes[0, 0].legend(loc="best", frameon=False, ncol=2, fontsize=8)
        fig.suptitle(
            f"Numerical policy   /   {chosen}     •     Returns rebased at each period, 2025 account reset",
            fontsize=12,
        )
        fig.savefig(out / "validation-review.png")
    plt.close(fig)
    return dict(rows=records, report=proof["report"], selected=chosen)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument(
        "--config", type=Path, default=Path("configs/research/rsi_numeric_policy.json")
    )
    a = p.parse_args()
    print(json.dumps(export(a.root, read(a.config), a.root / "figures")))
