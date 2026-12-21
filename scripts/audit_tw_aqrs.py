"""Audit a completed offline campaign without fitting or spending more account replays."""
from __future__ import annotations

import csv
import fcntl
import io
import json
from pathlib import Path
import sys

import numpy as np
import torch

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from downloader.artifact_io import atomic_write_json, atomic_write_text, sha256_file
from scripts.run_tw_aqrs import Campaign, digest, protocol, read
from stockagent.research import aqrs_tw as tw
from stockagent.storage_layout import admit_output


def require(condition, why):
    if not condition:
        raise ValueError(why)


def reconcile_choice(plan, decision, scores):
    """Recalculate the tie break separately from the controller."""
    eligible = [k for k, (u, dd, held) in scores.items() if dd <= plan["max_drawdown"] and held]
    choices = eligible or list(scores)
    cutoff = max(scores[k][0] for k in choices) - plan["tolerance_bp"]
    options = [k for k in choices if scores[k][0] >= cutoff]
    simple = [k for k in options if k.endswith(".direction")]
    name = sorted(simple or options, key=lambda k: (-scores[k][0], k))[0]
    expected = name if eligible and scores[name][0] > plan["tolerance_bp"] else "flat"
    require((name, expected) == (decision["diagnostic"], decision["selected"]), "decision mismatch")


def audit(root, design):
    plan = design["policy"]
    report = Campaign(root, design, verify=True).finish()
    lock, journal = read(root/"selection.json"), read(root/"journal.json")
    jobs = [a["id"] for a in journal["attempts"] if a["status"] == "done"]
    require(len(jobs) == len(set(jobs)) == report["unique_pairs"], "duplicate execution")
    require(jobs == list(dict.fromkeys(r["trial"] for r in report["requests"])), "execution order")
    phase = [k.startswith("review/") for k in jobs]
    require(phase == sorted(phase), "research after review")
    require(all(not e["trial"].startswith("review/") for e in lock["lineage"]), "leakage")
    require(lock["identity"] == digest(design), "identity")
    rows, summary = [], {}
    # Independently recompute feature-to-action hashes. Never call the account runner.
    for stage in ("pilot", "development", "review"):
        for clock in plan["slices"]:
            m = tw.load_market(plan, clock, stage)
            for job in jobs:
                prefix, key = job.split("/")
                if prefix != stage:
                    continue
                d = read(root/stage/f"trial-{key}.json")
                r = d["results"][clock]
                require(r["calendar"] == m.calendar.fingerprint and
                        r["dates"] == m.calendar.decision_dates.astype(str).tolist()
                        and r["account_days"] == len(m.calendar.dates), "calendar mismatch")
                action = tw.actions(m.observed, key, plan["margin_l1"])
                require(tw.digest(action.numpy()) == r["action_sha"], "action mismatch")
                require(int(m.observed.eligible.sum()) == r["eligible"], "eligibility")
                t = plan["periods"]["pilot"][2] if stage == "development" else 0
                logs = np.array(r["log_returns"])[t:]
                wealth = np.cumprod(np.r_[1., 1.+np.expm1(logs)])
                bp = float(np.log(wealth[-1])*1.e4 / len(logs))
                dd = float(np.max(1.-wealth/np.maximum.accumulate(wealth)))
                held = sum(r["active"][t:])
                summary.setdefault(job, []).append((bp, dd, held))
                rows.append(dict(trial=job, clock=clock, from_date=r["dates"][t], through=r["dates"][-1],
                                 scored_days=len(logs), held_days=held, net=wealth[-1]-1,
                                 daily_log_bp=bp, mdd=-dd, whole_tape_turnover=r["turnover"],
                                 whole_tape_simultaneous_days=r["both_days"], terminal_lots=r["terminal_lots"],
                                 receipt_sha256=journal["receipts"][job]))
            del m
    for method, info in lock["decisions"].items():
        ordered = [r["trial"] for r in report["requests"] if r["method"] == method]
        require(len(ordered) == 14 and len(set(ordered)) == 14, "method budget")
        require([k for k in ordered if k.startswith("review/")] ==
                ["review/"+info["diagnostic"], "review/"+info["paired"]], "unregistered review")
        scores = {}
        for key, score in info["validation"].items():
            bp, dd, held = zip(*summary["development/"+key])
            scores[key] = min(bp), max(dd), min(held)
            np.testing.assert_allclose([min(bp),-max(dd)], [score["worst_bp"],score["worst_mdd"]],
                                       rtol=0, atol=1.e-9)
        reconcile_choice(plan,info,scores)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
    atomic_write_text(root/"trials.csv", buf.getvalue())
    evidence = dict(check="source_calendar_actions_selection_and_daily_reconciliation",
                    account_reexecution=False, promotion=False, decision_rows=len(rows),
                    clocks=list(plan["slices"]), pairs=len(jobs), report=sha256_file(root/"report.json"),
                    selection=sha256_file(root/"selection.json"), csv=sha256_file(root/"trials.csv"),
                    verifier=sha256_file(Path(__file__)))
    atomic_write_json(root/"audit.json", evidence)
    return evidence


if __name__ == "__main__":
    design = protocol()
    root = admit_output(Path(design["policy"]["output"]), "training")
    torch.set_num_threads(1)
    with (root/"campaign.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        print(json.dumps(audit(root, design)))
