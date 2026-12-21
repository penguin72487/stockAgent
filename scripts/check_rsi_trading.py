"""Independent, read-only checks of the two-clock numerical policy archive."""

from __future__ import annotations
import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics
import sys

if __package__ in ("", None):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stockagent.research.numeric_policy import NumericPolicy


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(
        json.dumps(
            data, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()


def read(p):
    return json.loads(p.read_bytes())


def check_row(row, config, stage, offset):
    per_clock = {}
    days = None
    for clock in config["clocks"]:
        r = row["arms"][clock]
        calendar = r["dates"]
        a, b, n = config[stage]
        require(
            calendar == sorted(set(calendar))
            and [calendar[0], calendar[-1], len(calendar)] == [a, b, n]
            and b < "2026-01-01",
            "calendar drift",
        )
        require(days is None or days == calendar, "unaligned trading days")
        days = calendar
        logs = r["log_returns"]
        require(
            len(logs) == n
            and math.isclose(
                math.exp(math.fsum(logs)), r["terminal"], abs_tol=3e-5, rel_tol=3e-5
            ),
            "terminal wealth",
        )
        require(
            len(r["decision_lots"]) == n
            and all(len(digest) == 64 for digest in r["decision_lots"]),
            "missing contract-day evidence",
        )
        for i in range(n):
            require(
                (r["long"][i] and r["short"][i]) == r["both"][i]
                and (r["long"][i] or r["short"][i]) == r["active"][i],
                "holdings mismatch",
            )
        series = logs[offset:]
        capital = peak = 1.0
        dd = 0.0
        for v in series:
            capital *= math.exp(v)
            peak = max(peak, capital)
            dd = min(dd, capital / peak - 1)
        mu = statistics.fmean(series)
        risk = statistics.pstdev(series)
        neg = math.sqrt(math.fsum(min(0, x) ** 2 for x in series) / len(series))
        expected = dict(
            net=capital - 1,
            mdd=dd,
            bp=mu * 1e4,
            days=len(series),
            sharpe=math.sqrt(252) * mu / risk if risk else None,
            sortino=math.sqrt(252) * mu / neg if neg else None,
            **{k: sum(r[k][offset:]) for k in ("active", "short", "long", "both")},
        )
        observed = row["score"]["clocks"][clock]
        for k, v in expected.items():
            require(
                observed[k] is None
                if v is None
                else math.isclose(observed[k], v, abs_tol=1e-8, rel_tol=1e-8),
                "unverified " + k,
            )
        per_clock[clock] = expected
    return per_clock


def audit(root, config):
    registry = sha(read(root / "study.json"))
    report = read(root / "report.json")
    selection = read(root / "selection.json")
    require(
        registry == report["registry"] == selection["registry"]
        and not report["financial_admission"]
        and not selection["allow_paper"]
        and report["trading_orders"] == 0
        and not report["uses_2026"],
        "scope changed",
    )
    require(read(root / "progress.json")["phase"] == "complete", "partial run")
    search = config["search"]
    results = {}
    fits = {}
    count = 0
    for generation in range(1, search["rounds"] + 1):
        piece = read(root / f"generation-{generation}.json")
        require(
            piece["registry"] == registry
            and set(piece["proposals"]) == set(config["designs"]),
            "changed candidate families",
        )
        for kind, items in piece["proposals"].items():
            require(len(items) == search["population"], "unpaired budget")
            for key in items:
                bundle = read(root / "fit" / (key + ".json"))
                r = bundle["record"]
                require(
                    sha(r) == bundle["sha256"]
                    and r["registry"] == registry
                    and r["stage"] == "fit"
                    and sha(r["policy"]) == key
                    and r["policy"]["layout"] == config["designs"][kind],
                    "changed training trial",
                )
                stats = check_row(r, config, "fit", 0)
                score = min(a["bp"] for a in stats.values())
                fits.setdefault(kind, []).append((-score, key))
                count += 1
    eligible = []
    for kind, layout in config["designs"].items():
        model = read(root / "models" / (kind + ".json"))
        require(
            NumericPolicy.unpack(model).layout == layout
            and sha(model) == min(fits[kind])[1],
            "model not selected on fitting data",
        )
        result = {}
        train = read(root / "fit" / (sha(model) + ".json"))["record"]
        for stage, label, offset in [
            ("development", "validation", config["fit"][2]),
            ("review", "retrospective", 0),
        ]:
            payload = read(root / stage / (sha(model) + ".json"))
            row = payload["record"]
            ref = report[label][kind]
            require(
                row["registry"] == registry
                and row["stage"] == stage
                and row["policy"] == model
                and sha(row) == payload["sha256"] == ref["evidence"]
                and ref["policy_id"] == sha(model)
                and ref["score"] == row["score"],
                "review evidence changed",
            )
            result[label] = check_row(row, config, stage, offset)
            if stage == "development":
                for clock, r in row["arms"].items():
                    require(
                        r["dates"][offset] == config["validation_from"],
                        "bad validation period",
                    )
                    for field in (
                        "dates",
                        "decision_lots",
                        "log_returns",
                        "active",
                        "long",
                        "short",
                    ):
                        require(
                            train["arms"][clock][field] == r[field][:offset],
                            "noncausal fit prefix",
                        )
                worst = min(r["bp"] for r in result[label].values())
                if (
                    worst > search["min_validation_bp"]
                    and min(r["mdd"] for r in result[label].values())
                    >= -search["maximum_drawdown"]
                ):
                    eligible.append((-worst, len(model["parameters"]), kind))
        results[kind] = result
    chosen = min(eligible)[2] if eligible else "cash"
    require(
        selection["validation"] == report["validation"]
        and chosen == selection["selected"] == report["selected"],
        "selection mismatch",
    )
    return dict(
        report=sha(report),
        registry=registry,
        training_policies=count,
        chosen_by_2024=chosen,
        statistics=results,
        orders=0,
        financial_admission=False,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument(
        "--config", type=Path, default=Path("configs/research/rsi_numeric_policy.json")
    )
    opts = parser.parse_args()
    print(
        json.dumps(audit(opts.root, read(opts.config)), allow_nan=False, sort_keys=True)
    )
