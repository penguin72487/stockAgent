"""Reports for humans. The next-plan builder consumes development receipts only."""

from __future__ import annotations
import csv
import io
from pathlib import Path
import numpy as np
from downloader.artifact_io import atomic_write_bytes
from scripts.audit_rsi_opportunity import (
    BASE,
    ROOT,
    NIGHT,
    DAY,
    LATER,
    STUDY,
    a,
    audit,
    read,
    sha,
    need,
)


def proposal():
    accepted = audit(development_only=True)
    val = read(NIGHT / "selection.json")["validation"]
    follow = read(LATER / "development.json")
    costs = read(BASE / "day-v2-attribution.json")
    branches = read(BASE / "branch-valid/receipt.json")["summary"]
    differences = {}
    for c in a.CLOCKS:
        gap = lambda k: val[k]["scores"]["clocks"][c]["net"]
        differences[c] = dict(
            stopping_minus_joint=gap("stopping") - gap("joint"),
            stopping_minus_gate=gap("stopping") - gap("gate"),
            lot_ten_day={k: branches[c][k]["mean10"] for k in ("long", "short")},
        )

    def shortfall(k):
        price = [
            r["valid"]["net"]
            for r in costs
            if r["kind"] == k and r["case"] == "costless"
        ]
        net = [
            r["valid"]["net"]
            for r in costs
            if r["kind"] == k and r["case"] == "primary"
        ]
        return dict(
            primary=net,
            no_cost=price,
            follow_up=follow[k]["stats"]["net"],
            minimum_bp=follow[k]["worst_bp"],
        )

    hypotheses = []
    if all(d["stopping_minus_joint"] > 0 for d in differences.values()):
        hypotheses.append(
            "Challenge the shared filter with a calibrated survival distribution for a future feasible adjustment. Keep missing evidence, expiry and right censoring separate."
        )
    if any(d["lot_ten_day"]["short"] < 0 for d in differences.values()):
        hypotheses.append(
            "Compare paired continuation values for the first and subsequent units using fit-only randomized groups and nonoverlapping label blocks. Treat opportunity clock as context."
        )
    if any(
        min(shortfall(k)["no_cost"]) > max(shortfall(k)["primary"])
        for k in ("tx", "cash")
    ):
        hypotheses.append(
            "Fit per-action cost and net benefit jointly before ranking. Calibrate abstention out of block, de-duplicate correlated alternatives, and compare to the locked parent and cash."
        )
    hypotheses.append(
        "Lock separate market studies. Verify the historical terminal restriction with an independent contemporary information set. No later outcomes or transaction permissions enter a proposal."
    )
    return dict(
        study=STUDY,
        through="2023-12-29",
        development_reused=True,
        controls=accepted["overnight"],
        contrasts=differences,
        day={k: shortfall(k) for k in ("tx", "cash")},
        architecture_only=dict(guidance=hypotheses, digest=sha(hypotheses)),
        launch=False,
        armed=False,
    )


def rows():
    for stage in ("validation", "diagnostic", "review"):
        meta = (
            read(NIGHT / "selection.json")["validation"]
            if stage == "validation"
            else read(NIGHT / "report.json")["history"][stage]
        )
        offset = 1972 if stage == "validation" else 0
        dates = read(NIGHT / stage / "axis.json")["dates"][offset:]
        for k, v in meta.items():
            arms = read(NIGHT / stage / (v["id"] + ".json"))["record"]["arms"]
            for c, x in arms.items():
                inv = {field: sum(z[offset:]) for field, z in x["inventory"].items()}
                yield "overnight-" + c, k, stage, dates, x["log_returns"][offset:], inv
    for kind in ("tx", "cash"):
        for stage, offset in (("valid", 455), ("historical", 0)):
            files = [
                (v["key"], DAY / kind / stage / (v["key"] + ".npz"))
                for v in read(DAY / kind / (stage + ".json"))
            ]
            files.append(
                ("reservation", LATER / kind / ("dev.npz" if offset else "history.npz"))
            )
            for k, p in files:
                with np.load(p, allow_pickle=False) as z:
                    dates = z["days"][offset:]
                    for lo, hi, label in (
                        [(0, len(dates), "validation")]
                        if offset
                        else [(0, 242, "diagnostic"), (242, len(dates), "review")]
                    ):
                        yield (
                            "intraday-" + kind,
                            k,
                            label,
                            list(dates[lo:hi]),
                            z["ret"][offset + lo : offset + hi].tolist(),
                            {},
                        )


def table(path, records):
    dest = io.StringIO()
    w = csv.DictWriter(dest, fieldnames=records[0].keys())
    w.writeheader()
    w.writerows(records)
    atomic_write_bytes(path, dest.getvalue().encode("utf-8-sig"))


def chart(path, curves):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates
    from matplotlib import font_manager

    f = Path("/root/.local/share/fonts/stockagent-qa-msjh.ttc")
    if f.exists():
        font_manager.fontManager.addfont(f)
        plt.rcParams["font.family"] = font_manager.FontProperties(fname=f).get_name()
    plt.rcParams["axes.unicode_minus"] = False
    fig, axs = plt.subplots(2, 2, figsize=(13, 7.5), layout="constrained")
    for ax, (scope, label) in zip(
        axs.ravel(),
        [
            ("overnight-0845", "隔夜期貨 08:45"),
            ("overnight-0900", "隔夜期貨 09:00"),
            ("intraday-tx", "大台當沖"),
            ("intraday-cash", "現股當沖"),
        ],
        strict=True,
    ):
        overnight = scope.startswith("overnight")
        series = (
            ["gate", "joint", "stopping", "freedom"]
            if overnight
            else [
                k
                for s, k in curves
                if s == scope and (k.startswith("level-") or k == "reservation")
            ]
        )
        ax.axhline(1, color="#8C9BA3", lw=0.9, ls="--", label="現金")
        for k, color in zip(series, ["#304F81", "#D36A35", "#14846F", "#955A8D"]):
            dates, nav = curves[scope, k]
            name = {
                "stopping": "下次機會",
                "joint": "合併估值",
                "gate": "門控",
                "freedom": "自由成本",
                "reservation": "費後篩選＊",
            }.get(k, "線性")
            ax.plot(
                np.array(dates, dtype="datetime64[D]"),
                nav,
                label=name,
                color=color,
                lw=1.3,
            )
        ax.set_title(label, loc="left", weight="normal")
        ax.grid(axis="y", color="#EDF1F2")
        ax.spines[["top", "right"]].set_visible(False)
        ax.xaxis.set_major_locator(
            mdates.YearLocator() if overnight else mdates.MonthLocator(bymonth=[1, 7])
        )
        ax.xaxis.set_major_formatter(
            mdates.DateFormatter("%Y" if overnight else "%Y/%m")
        )
        ax.legend(loc="best", fontsize=8, ncols=3, frameon=False)
    fig.suptitle(
        "費後淨值  ·  上排 2019–2023，下排 2022–2023  ·  ＊追加探索，共用驗證期",
        fontsize=15,
    )
    buffer = io.BytesIO()
    fig.savefig(buffer, format="png", dpi=148)
    plt.close(fig)
    atomic_write_bytes(path, buffer.getvalue())


def sensitivity():
    """Resample whole calendar months together because ten-day branches overlap."""
    raw = read(BASE / "branch-valid/validation.json")
    months = sorted({v["date"][:7] for v in raw})
    labels = {month: i for i, month in enumerate(months)}
    rng = np.random.default_rng(620121)
    rows = []
    for width in (1, 3):
        groups = (len(months) + width - 1) // width
        samples = rng.integers(0, groups, (5000, groups))
        for c in a.CLOCKS:
            for sign in (0, 1, -1):
                x = [
                    r
                    for r in raw
                    if r["clock"] == c and (not sign or r["sign"] == sign)
                ]
                index = [labels[r["date"][:7]] // width for r in x]
                counts = np.bincount(index, minlength=groups)
                y = np.array([r["d10"] for r in x])
                weighted = np.bincount(index, weights=y, minlength=groups)
                full = counts[samples].sum(1)
                simulated = weighted[samples].sum(1)[full > 0] / full[full > 0]
                lo, hi = np.quantile(simulated, [0.025, 0.975])
                rows.append(
                    dict(
                        clock=c,
                        side={0: "all", 1: "long", -1: "short"}[sign],
                        calendar_months=width,
                        events=len(y),
                        mean_bp=y.mean(),
                        lo_bp=lo,
                        hi_bp=hi,
                    )
                )
    return rows


def export():
    audit()
    d = ROOT / "evaluation_v2"
    d.mkdir(exist_ok=True)
    summary, inventory, daily = [], [], []
    curves = {}
    tx = a.benchmark()
    for scope, key, phase, dates, logs, inv in rows():
        stamp = dict(scope=scope, model=key, stage=phase)
        if inv:
            inventory.append(dict(**stamp, **inv))
        pnl = np.array([tx[day] for day in dates])
        nav = np.exp(np.cumsum(logs))
        for day, x, v in zip(dates, logs, nav, strict=True):
            daily.append(dict(**stamp, date=day, net_log=x, nav=v))
        summary.append(
            dict(
                **stamp,
                start=dates[0],
                end=dates[-1],
                **a.curve(logs),
                tx_down_log_bp=float(np.mean(np.array(logs)[pnl < 0]) * 1e4),
                tx_up_log_bp=float(np.mean(np.array(logs)[pnl > 0]) * 1e4),
            )
        )
        if phase == "validation":
            curves[scope, key] = (dates, nav)
    table(d / "metrics.csv", summary)
    table(d / "daily.csv", daily)
    table(d / "inventory.csv", inventory)
    common = []
    for (scope, key), (dates, nav) in curves.items():
        offset = int(np.searchsorted(dates, "2022"))
        cut = nav[offset:] / (nav[offset - 1] if offset else 1)
        need(
            len(cut) == 485
            and dates[offset] == "2022-01-03"
            and dates[-1] == "2023-12-29",
            "calendar changed",
        )
        common.append(
            dict(scope=scope, model=key, **a.curve(np.diff(np.log(np.r_[1, cut]))))
        )
    table(d / "common.csv", common)
    table(d / "single_lot.csv", sensitivity())
    chart(d / "validation.png", curves)
    return dict(
        out=str(d),
        series=len(summary),
        daily=len(daily),
        inventories=len(inventory),
        units="log returns, population std, downside RMS, sqrt(252), TX PnL excludes deposits",
        armed=False,
    )
