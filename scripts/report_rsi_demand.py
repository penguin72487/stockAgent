"""Read-only evaluation of the locked candidates. Also exports unrounded financial evidence."""

from __future__ import annotations
import csv
import io
import math
from pathlib import Path
import statistics

from scripts.audit_rsi_demand import (
    ROOT,
    IDENTITY,
    CLOCKS,
    file_sha,
    read,
    require,
    sha,
    curve,
    audit,
)

OPS = Path("artifacts/operations/rsi-demand-20261221")
OLD = Path("artifacts/markets/tw_rsi_numeric_20261221_v2")
PROOF = "62b1ccc93ee13c27d7fa5ac2c754ed5678094b30cfb59a1455725900ed038922"
NAMES = dict(
    gate="門控重訓",
    gate_lots="門控＋整口",
    odd="方向對稱",
    split="共同與相對分流",
    split_lots="分流＋整口",
    alternative="分歧訊號＋整口",
)


def selected(series, clock, name, stage):
    if name == "previous":
        p = read(OLD / "models/design0.json")
        root = OLD / ("review" if stage == "review" else "development")
    else:
        p = series[name]["policy"]
        root = ROOT / stage
    doc = read(root / (sha(p) + ".json"))
    require(sha(doc["record"]) == doc["sha256"], "changed ledger")
    return doc["record"]["arms"][clock]


def readbacks():
    rr = read(OPS / "cpu-reload.json")
    graph = read(OPS / "graph-reload.json")
    require(rr["study"] == graph["study"] == IDENTITY, "reload mismatch")
    for stage, receipt in rr["payload"].items():
        require(
            receipt["arms"] == 12 and set(receipt["verified"]) == set(NAMES),
            "incomplete replays",
        )
        for k, h in receipt["verified"].items():
            model = read(ROOT / "models" / (k + ".json"))
            require(
                sha(read(ROOT / stage / (sha(model) + ".json"))["record"]["arms"]) == h,
                "ledger replay",
            )
    cert = OPS / "attr-v1.json"
    require(
        file_sha(cert)
        == "6ccd2555012c1348ca94b4452cb30647d7e11eec77b6a9ad46b1d93758533166",
        "unverified decomposition",
    )
    data = read(cert)
    require(data["study"] == IDENTITY, "unrelated decomposition")
    outputs = []
    lines = []
    paths = {}
    for stage in ("validation", "diagnostic", "review"):
        book = read(ROOT / "fit-lock.json")
        if stage == "validation":
            book.update(read(ROOT / "fixed-pairs.json"))
        else:
            book["previous"] = None
        offset = 1972 if stage == "validation" else 0
        dates = read(ROOT / stage / "dates.json")[offset:]
        for c in CLOCKS:
            history = data["arms"][c]["history"][stage]
            require(set(book) == set(history), "missing model")
            for name, row in history.items():
                arm = selected(book, c, name, stage)
                require(row["original_lots_sha"] == arm["lots_sha"], "unmatched lots")
                tx = row["totals"]
                require(
                    all(
                        math.isclose(math.fsum(row["components"][k]), v, abs_tol=1e-5)
                        for k, v in tx.items()
                        if k != "traded"
                    ),
                    "flow",
                )
                logs = arm["log_returns"][offset:]
                vals = curve(logs)
                require(len(logs) == len(dates), "date count")
                paths[stage, c, name] = dates, logs
                n = 0
                residual = 0
                for i, dt in enumerate(row["dates"]):
                    z = {k: s[i] for k, s in row["components"].items()}
                    decision = n < len(dates) and dt == dates[n]
                    lines.append(
                        dict(
                            period=stage,
                            clock=c,
                            model=name,
                            account_date=dt,
                            decision_day=decision,
                            decision_log_return=logs[n] if decision else "",
                            **z,
                        )
                    )
                    if decision:
                        n += 1
                        residual += int(z["residual_im"] < 0)
                require(
                    n == len(dates) and residual == row["negative_residual"],
                    "missing decision",
                )
                outputs.append(
                    dict(
                        period=stage,
                        clock=c,
                        model=name,
                        **vals,
                        negative_initial_margin_days=row["negative_chosen"],
                        negative_ending_margin_days=residual,
                        close_lots=tx["exit_lots"],
                        gap_and_events_twd=tx["gap"],
                        session_twd=tx["session"],
                        entry_total_twd=tx["entry"],
                        terminal_total_twd=tx["terminal"],
                        commission_twd=tx["fee"],
                        tax_twd=tx["entry"] + tx["terminal"] - tx["fee"],
                        net_attributed_twd=row["net_twd"],
                    )
                )
    require(len(outputs) == 46, "incomplete coverage")
    return outputs, lines, paths


def timings():
    base = OPS / "benchmark-v2"
    main = read(base / "summary.json")
    cold = read(OPS / "cached-v1/summary.json")
    hot = read(OPS / "hot-v1/runs.json")
    for i, v in enumerate(main):
        require(
            v["proof"] == sha(read(base / str(i) / "financial.json")) == PROOF,
            "unmatched profile",
        )
    for v in cold["cases"]:
        require(
            v["proof"]
            == sha(read(OPS / "cached-v1" / v["phase"] / "financial.json"))
            == PROOF,
            "cache mismatch",
        )
    for i, v in enumerate(hot["rows"]):
        require(
            v["proof"]
            == sha(read(OPS / "hot-v1" / str(i) / "financial.json"))
            == PROOF,
            "resident proof",
        )

    def extract(rows, label):
        chosen = [x["wall_s"] for x in rows if x["tag"] == label]
        require(len(chosen) == 2, "incomplete trial pair")
        return statistics.mean(chosen)

    return dict(
        fresh={tag: extract(main, tag) for tag in ("serial", "original12", "shared20")},
        cache_build=cold["cases"][0]["wall_s"],
        repeat=extract(cold["cases"][1:], "shared20"),
        resident={tag: extract(hot["rows"], tag) for tag in ("resolve", "certified")},
        proof=PROOF,
    )


def render(paths):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import font_manager
    import numpy as np

    font = Path.home() / ".local/share/fonts/stockagent-qa-msjh.ttc"
    if font.is_file():
        font_manager.fontManager.addfont(font)
    fonts = {f.name for f in font_manager.fontManager.ttflist}
    zh = next(
        (
            f
            for f in (
                "Microsoft JhengHei",
                "Microsoft JhengHei UI",
                "Noto Sans CJK TC",
                "Noto Sans CJK JP",
                "Noto Serif CJK JP",
            )
            if f in fonts
        ),
        None,
    )
    with plt.rc_context(
        {
            "font.family": zh or "DejaVu Sans",
            "axes.unicode_minus": False,
            "font.size": 11,
        }
    ):
        fig, ax = plt.subplots(2, 1, figsize=(11, 7.4), sharex=True, sharey=True)
        for i, c in enumerate(CLOCKS):
            a = ax[i]
            for k, color in zip(
                NAMES,
                ["#006167", "#2891aa", "#627084", "#dc7445", "#914182", "#9e3037"],
            ):
                dates, logs = paths["validation", c, k]
                x = np.array(dates, dtype="datetime64[D]")
                a.plot(
                    x,
                    100 * np.expm1(np.cumsum(logs)),
                    label=NAMES[k] if zh else k,
                    color=color,
                    lw=1.45,
                )
            a.axhline(0, lw=0.7, color="#888888")
            a.set_xlim(np.datetime64("2019-01-01"), np.datetime64("2023-12-31"))
            a.set_ylabel("費後累積報酬 (%)" if zh else "Net return (%)")
            a.set_title(c[:2] + ":" + c[2:], loc="left", fontweight="bold")
            a.spines[["top", "right"]].set_visible(False)
            a.grid(alpha=0.15)
        fig.suptitle(
            "期貨連續驗證   2019–2023   ｜   結轉既有持倉，首日前淨值設為 1"
            if zh
            else "Futures validation   2019–2023   ·   Inventory carried forward",
            size=16,
        )
        fig.legend(
            *ax[0].get_legend_handles_labels(),
            ncol=3,
            loc="upper center",
            bbox_to_anchor=(0.5, 0.935),
            frameon=False,
        )
        fig.subplots_adjust(top=0.802, bottom=0.08, hspace=0.24)
        s = io.BytesIO()
        fig.savefig(s, format="png", dpi=145, bbox_inches="tight")
        plt.close(fig)
        return s.getvalue()


def export():
    from downloader.artifact_io import atomic_write_bytes

    report = audit()
    outputs, lines, paths = readbacks()
    times = timings()
    directory = ROOT / "evaluation"
    directory.mkdir(mode=0o700, exist_ok=True)
    results = {}
    for key, rows in (("metrics", outputs), ("account", lines)):
        f = io.StringIO()
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
        path = directory / (key + ".csv")
        atomic_write_bytes(path, f.getvalue().encode("utf-8-sig"), mode=0o600)
        results[path.name] = file_sha(path)
    path = directory / "validation.png"
    atomic_write_bytes(path, render(paths), mode=0o600)
    results[path.name] = file_sha(path)
    return dict(
        report=report["report"],
        paths=len(outputs),
        events=len(lines),
        timings=times,
        outputs=results,
    )
