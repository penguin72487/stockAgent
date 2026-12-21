"""Verified financial tables and measured last-fold throughput for the inventory research turn."""

import csv
import io
import math
import statistics
from pathlib import Path
from downloader.artifact_io import atomic_write_bytes
from scripts.audit_rsi_inventory import (
    ROOT,
    BASE,
    STUDY,
    TRIALS,
    a,
    read,
    need,
    sha,
    audit,
    development,
    NAMES,
)

PINS = {
    "gpu-v1/summary.json": "c667a4024bf7bc2bbefbf5ab051a8890774048b1c20f7dacd935482d753484d6",
    "throughput/summary.json": "6e69874b74747acef4b58752b0be6a434bc313c6f0524a7974a11088e9a703fc",
    "timing/summary.json": "b2ef299b198cafd2b1bcc541304e3689c871389a3ef036ab7470465ca19ab403",
    "v3-acceptance/time.json": "7db8474de0044b8c9bd3f3462f46e9f212d71d081206756ae27d84f55975ea81",
    "prefix/summary.json": "fedd2ea773972ea6734ae4cd6d44c88389a0306e2902fe256d6f7f88facac75d",
    "v4-acceptance/time.json": "84047f9fcdaf513e761a58f99179f419291d6898c84ac1c06ce89770b98554e5",
}


def timings():
    for key, pin in PINS.items():
        need(a.file_sha(BASE / key) == pin, "unverified profile")
    stats = {}
    for name, first, second in [
        ("timing", "reference", "shared"),
        ("throughput", "shared", "parallel"),
        ("prefix", "parallel", "prefix"),
    ]:
        trials = read(BASE / name / "summary.json")
        order = (
            [second, first, first, second]
            if name == "prefix"
            else [first, second, second, first]
        )
        need([r["tag"] for r in trials] == order, "protocol")
        for i, v in enumerate(trials):
            need(
                sha(read(BASE / name / str(i) / "proof.json")) == v["proof"] == TRIALS,
                "incompatible replay",
            )

        def summarize(tag):
            group = [v for v in trials if v["tag"] == tag]
            return {
                k: statistics.fmean(x[k] for x in group)
                for k in (
                    "wall_s",
                    "cpu_s",
                    "verify_s",
                    "train_s",
                    "validate_s",
                    "reload_s",
                )
            }

        x, y = summarize(first), summarize(second)
        stats[name] = {first: x, second: y, "speedup": x["wall_s"] / y["wall_s"]}
    need(
        sha(read(BASE / "v3-acceptance/proof.json"))
        == read(BASE / "v3-acceptance/time.json")["proof"]
        == sha(read(BASE / "v4-acceptance/proof.json"))
        == read(BASE / "v4-acceptance/time.json")["proof"]
        == TRIALS,
        "entry point drift",
    )
    return stats


def results():
    sel, fix = development()
    bench = a.benchmark()
    report = read(ROOT / "report.json")
    replay = read(BASE / "gpu-v1/summary.json")
    need(replay["study"] == STUDY and replay["mode"] == "cuda", "device study")
    metrics = []
    flows = []
    paths = {}
    worst = 0.0
    for stage in ("validation", "diagnostic", "review"):
        models = (
            {**sel["validation"], **fix}
            if stage == "validation"
            else report["retrospective"][stage]
        )
        start = 1972 if stage == "validation" else 0
        dates = read(ROOT / stage / "axis.json")["dates"][start:]
        for c in a.CLOCKS:
            proof = replay["clocks"][c]["results"][stage]
            path = BASE / "gpu-v1" / f"{stage}-{c}.json"
            need(
                a.file_sha(path) == proof["sha256"]
                and proof["n"] == proof["verified"] == len(models),
                "partial replay",
            )
            book = read(path)
            for k, v in models.items():
                raw = read(ROOT / stage / (v["id"] + ".json"))["record"]["arms"][c]
                side = book[k]
                dev = side["device"]
                need(
                    side["verified"] and dev["requests"] and dev["lots"],
                    "request or integer mismatch",
                )
                worst = max(worst, dev["daily_max"])
                logs = raw["log_returns"][start:]
                paths[stage, k, c] = (dates, logs)
                n = 0
                empty = 0
                flat = 0
                idle = 0
                active_short = 0
                changed = 0
                for j, day in enumerate(side["dates"]):
                    decision = n < len(dates) and day == dates[n]
                    row = {key: col[j] for key, col in side["daily"].items()}
                    no_order = row["orders_lots"] == 0
                    flat += int(decision and not row["residual_lots"])
                    empty += int(decision and no_order)
                    idle += int(decision and no_order and row["residual_lots"] > 0)
                    active_short += int(decision and row["residual_im"] < 0)
                    changed += int(decision and row["orders_lots"] > 0)
                    if decision:
                        need(
                            raw["residual_lots"][start + n] == row["residual_lots"]
                            and raw["end_im"][start + n] == row["residual_im"],
                            "ending inventory drift",
                        )
                    flows.append(
                        dict(
                            period=stage,
                            model=k,
                            clock=c,
                            account_date=day,
                            decision=decision,
                            net_log=logs[n] if decision else "",
                            target_signed_margin=raw["net_target"][start + n]
                            if decision
                            else "",
                            **row,
                        )
                    )
                    n += int(decision)
                need(n == len(dates) == changed + empty, "event coverage")
                z = side["totals"]
                for field in side["daily"]:
                    if field in z:
                        need(
                            math.isclose(
                                math.fsum(side["daily"][field]), z[field], abs_tol=0.001
                            ),
                            "aggregate flow",
                        )

                def average(positive):
                    return (
                        statistics.fmean(
                            x
                            for x, day in zip(logs, dates)
                            if bench[day] * positive > 0
                        )
                        * 1.0e4
                    )

                metrics.append(
                    dict(
                        period=stage,
                        model=k,
                        clock=c,
                        **a.curve(logs),
                        negative_end_margin_days=active_short,
                        no_adjustment_days=empty,
                        no_adjustment_with_carry=idle,
                        flat_after_close=flat,
                        up_mean_bp=average(1),
                        down_mean_bp=average(-1),
                        session_twd=z["session"],
                        gap_events_twd=z["gap"],
                        commission_twd=z["fee"],
                        tax_twd=z["entry"] + z["terminal"] - z["fee"],
                        change_lots=z["orders_lots"],
                        terminal_lots=z["exit_lots"],
                        residual_lot_days=z["residual_lots"],
                    )
                )
    need(len(metrics) == 36, "partial result")
    return metrics, flows, paths, worst


def chart(paths):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib import font_manager
    import numpy as np

    font = Path.home() / ".local/share/fonts/stockagent-qa-msjh.ttc"
    zh = font.is_file()
    if zh:
        font_manager.fontManager.addfont(font)
    with plt.rc_context(
        {
            "font.family": font_manager.FontProperties(fname=font).get_name()
            if zh
            else "DejaVu Sans",
            "font.size": 11,
            "axes.unicode_minus": False,
        }
    ):
        fig, axes = plt.subplots(2, 1, figsize=(11, 7.1), sharex=True, sharey=True)
        for ax, c in zip(axes, a.CLOCKS):
            for k, label, color in zip(
                NAMES,
                ["上一代門控", "現金", "合併估值", "分段估值", "狀態交互"],
                ["#096568", "#96a0ab", "#1d74b7", "#dd6a28", "#80438d"],
            ):
                ds, series = paths["validation", k, c]
                ax.plot(
                    np.asarray(ds, dtype="datetime64[D]"),
                    100 * np.expm1(np.cumsum(series)),
                    lw=1.6,
                    color=color,
                    label=label if zh else k,
                    ls="--" if k == "cash" else "-",
                )
            ax.set_title(c[:2] + ":" + c[2:], loc="left")
            ax.spines[["top", "right"]].set_visible(False)
            ax.set_ylabel("費後累積報酬 (%)" if zh else "Net return (%)")
            ax.grid(alpha=0.16)
            ax.set_xlim(np.datetime64("2019-01-01"), np.datetime64("2023-12-31"))
        fig.suptitle(
            "下一口的價值   ｜   期貨連續驗證   2019–2023"
            if zh
            else "Futures validation 2019–2023",
            fontsize=16,
            y=0.98,
        )
        fig.legend(
            *axes[0].get_legend_handles_labels(),
            loc="upper center",
            bbox_to_anchor=(0.5, 0.928),
            ncol=5,
            frameon=False,
        )
        fig.subplots_adjust(top=0.84, hspace=0.25)
        stream = io.BytesIO()
        fig.savefig(stream, format="png", dpi=144, bbox_inches="tight")
        plt.close(fig)
        return stream.getvalue()


def export():
    summary = audit()
    summary["profile"] = timings()
    metrics, flows, paths, worst = results()
    directory = ROOT / "evaluation"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    outputs = {"validation.png": chart(paths)}
    for filename, records in (("metrics.csv", metrics), ("account.csv", flows)):
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
        outputs[filename] = buf.getvalue().encode("utf-8-sig")
    for k, v in outputs.items():
        atomic_write_bytes(directory / k, v, mode=0o600)
    return dict(
        **summary,
        paths=len(metrics),
        events=len(flows),
        cuda_max_log_difference=worst,
        outputs={k: a.file_sha(directory / k) for k in outputs},
    )
